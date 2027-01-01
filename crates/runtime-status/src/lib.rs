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

//! Runtime component status tracking.
//!
//! Holds [`RuntimeStatus`], the shared tracker of per-component load status
//! (`dataset:`, `model:`, `catalog:`, …), overall runtime readiness
//! ([`RuntimeReadyState`]), and the shutdown [`tokio_util::sync::CancellationToken`].
//! It depends only on below-runtime crates (the status enum and the metrics
//! definitions), so components below the `runtime` orchestrator can report and
//! await status without depending on `runtime`.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use datafusion_common::TableReference;
use opentelemetry::KeyValue;

// Re-export ComponentStatus from the shared API types crate
pub use runtime_api_types::v1::ComponentStatus;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RuntimeReadyState {
    #[default]
    OnLoad,
    OnRegistration,
}

/// Whether a component in `Error` holds back [`RuntimeStatus`] readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnhealthyComponents {
    Block,
    Allow,
}

/// Why a readiness wait returned.
///
/// Every `wait_for_*` helper races the awaited status against the runtime's
/// shutdown token, so a wait always returns — but only [`WaitOutcome::Reached`]
/// means the status was actually observed. Callers that go on to do work must
/// check this: treating [`WaitOutcome::ShuttingDown`] as ready would start work
/// (a refresh, a checkpoint, a scheduler ack) on a runtime that is tearing down.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    /// The awaited status was observed.
    Reached,
    /// The runtime began shutting down before the awaited status was observed
    /// (or the status tracker itself was dropped, which only happens at
    /// teardown). The awaited status was never reached.
    ShuttingDown,
}

/// Per-component state stored in the `statuses` map.
///
/// The `notifier` is created lazily the first time a caller subscribes via
/// `get_or_create_notifier`; components that are never waited on carry no
/// watch-channel overhead.
#[derive(Debug)]
struct ComponentState {
    status: ComponentStatus,
    notifier: Option<watch::Sender<ComponentStatus>>,
    /// The dataset or view of a `dataset:` or `view:` entry. Its key holds the
    /// name as `Display` writes it, which does not parse back to the same
    /// reference for every name: a quoted `"Mixed"` would read back lowercased,
    /// and a quoted `"a.b"` as two parts.
    table: Option<TableReference>,
}

/// When a dataset was last refreshed and when its next scheduled refresh is due.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DatasetFreshness {
    /// When the last successful refresh completed.
    pub last_refresh: Option<std::time::SystemTime>,
    /// When the next scheduled refresh is due; stays at that time, in the past,
    /// until a refresh succeeds.
    pub next_refresh: Option<std::time::SystemTime>,
}

#[derive(Clone, Debug)]
pub struct RuntimeStatus {
    /// Stores the current status of all components with optional notifiers.
    statuses: Arc<RwLock<HashMap<String, ComponentState>>>,
    /// Tracks components that have been in the Ready state at least once.
    ever_ready_components: Arc<RwLock<HashSet<String>>>,
    /// Components that entered `Error` before their first `Ready`. Cleared on
    /// first `Ready`. Used only by [`Self::is_ready_allowing_unhealthy`]: retry
    /// passes through `Refreshing`/`Initializing` must not flip that probe.
    failed_before_first_ready: Arc<RwLock<HashSet<String>>>,
    /// When each dataset was last refreshed and is next due, by dataset name.
    dataset_freshness: Arc<RwLock<HashMap<String, DatasetFreshness>>>,
    /// The parent refresher that schedules each synchronized dataset.
    dataset_refresh_sources: Arc<RwLock<HashMap<TableReference, TableReference>>>,
    /// For each dataset whose acceleration is built, whether it is shared with
    /// other instances through one location and, if so, the instance that
    /// writes it, by instance ID. A dataset with no entry is not known yet.
    dataset_writers: Arc<RwLock<HashMap<TableReference, WriterEntry>>>,
    /// Tracks if the runtime is in the process of shutting down.
    is_shutdown: Arc<AtomicBool>,
    /// Controls how runtime readiness is computed.
    ready_state: Arc<RwLock<RuntimeReadyState>>,
    /// Cancellation token that is cancelled when the runtime is shutting down.
    /// Used to make background retry loops promptly exit on shutdown.
    shutdown_token: CancellationToken,
    /// A refresh can finish before registration or cache warmup has completed.
    dataset_ready_hold: Arc<RwLock<DatasetReadyHold>>,
    /// `true` from [`Self::hold_ready_for_components`] until
    /// [`Self::release_ready_for_components`]. Components without a status are missing from
    /// [`Self::statuses`] meanwhile, so the ones in it do not say whether the runtime is ready.
    components_pending: Arc<AtomicBool>,
    /// Outbound Spice Cloud management connection. Kept out of the component
    /// readiness map so a failed Cloud export cannot flip `/v1/ready`.
    management: Arc<RwLock<Option<ManagementConnectionStatus>>>,
    /// Datasets that skipped at least one CDC change event because it could not
    /// be decoded. [`ComponentStatus::Ready`] is ignored for these until
    /// [`Self::clear_changes_decode_degraded`] (a successful full refresh or
    /// snapshot) or process restart, so a later valid event cannot hide the gap.
    changes_decode_degraded: Arc<RwLock<HashSet<String>>>,
}

#[derive(Debug, Default)]
struct DatasetReadyHold {
    /// Pending statuses visible to the warmup scheduler.
    warmup: Option<HashSet<TableReference>>,
    /// A dataset in recovery cannot even be warmed yet. Track the latest
    /// registration so that dropping a superseded one cannot release it.
    recovering: HashMap<TableReference, RecoveryHold>,
}

#[derive(Debug)]
struct RecoveryHold {
    owner: Arc<()>,
    pending_ready: bool,
    failed_replay: Option<String>,
    error_during_recovery: bool,
}

const LATEST_TIMESTAMP_ERROR_PREFIX: &str =
    "Failed to find latest timestamp in accelerated table: External error: ";
const LATEST_TIMESTAMP_ERROR_SUFFIX: &str = ". Is the 'time_column' parameter correct?";
const UNREADABLE_LOG_SOURCE_SUFFIX: &str = "' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne";

fn is_recovery_gate_error(message: &str, gate_error: &str) -> bool {
    message == gate_error
        || message
            .strip_prefix(LATEST_TIMESTAMP_ERROR_PREFIX)
            .and_then(|source| source.strip_suffix(LATEST_TIMESTAMP_ERROR_SUFFIX))
            == Some(gate_error)
}

fn is_unreadable_ingest_log_error(table: &TableReference, message: &str) -> bool {
    let record =
        format!("Failed to query dataset '{table}' (cayenne): acknowledged ingest log record ");
    let source = message
        .strip_prefix(LATEST_TIMESTAMP_ERROR_PREFIX)
        .and_then(|wrapped| wrapped.strip_suffix(LATEST_TIMESTAMP_ERROR_SUFFIX))
        .unwrap_or(message);
    let Some((seq, path)) = source
        .strip_prefix(&record)
        .and_then(|record| record.strip_suffix(UNREADABLE_LOG_SOURCE_SUFFIX))
        .and_then(|record| record.split_once(" of '"))
    else {
        return false;
    };
    seq.parse::<u64>().is_ok() && !path.is_empty()
}

/// Defers the first `Ready` while an installed dataset replays its writes.
/// An unfinished registration leaves its hold in place until the retry or
/// replacement takes over, including for a refresh that finishes late.
#[must_use]
pub struct DatasetRecovery<'a> {
    status: &'a RuntimeStatus,
    table: &'a TableReference,
    owner: Arc<()>,
    finished: bool,
    replay_gate_error: Option<String>,
    cleared_read_errors: Vec<String>,
    prior_recovery_error: Option<String>,
}

impl DatasetRecovery<'_> {
    /// Publish a deferred `Ready`, subject to any cache warmup still in progress.
    pub fn finish(mut self) {
        self.finished = true;
    }

    /// Publish `Ready` after replay when the visible error came from the
    /// recovery gate or a failed prior recovery. Preserve a new refresh error.
    pub fn finish_ready(self, replay_gate_error: String) {
        self.finish_ready_clearing(replay_gate_error, Vec::new());
    }

    /// Publish `Ready` after replay, also clearing the exact read errors that
    /// replay resolved, including their latest-timestamp refresh wrappers.
    pub fn finish_ready_clearing(
        mut self,
        replay_gate_error: String,
        cleared_read_errors: Vec<String>,
    ) {
        self.replay_gate_error = Some(replay_gate_error);
        self.cleared_read_errors = cleared_read_errors;
        self.finished = true;
    }

    /// Keep the exact replay failure so a successful retry can clear its
    /// resulting status without clearing an unrelated refresh failure.
    pub fn record_failed_replay(&self, error: &str) {
        if error.is_empty() {
            return;
        }
        let mut hold = self
            .status
            .dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(current) = hold.recovering.get_mut(self.table)
            && Arc::ptr_eq(&current.owner, &self.owner)
        {
            current.failed_replay = Some(error.to_owned());
        }
    }
}

impl Drop for DatasetRecovery<'_> {
    fn drop(&mut self) {
        let mut hold = self
            .status
            .dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(current) = hold.recovering.get(self.table) else {
            return;
        };
        if !Arc::ptr_eq(&current.owner, &self.owner) {
            return;
        }
        if !self.finished {
            return;
        }
        let replay_ready = self.replay_gate_error.as_ref().is_some_and(|gate_error| {
            match self.status.get_dataset_status(self.table) {
                Some(ComponentStatus::Initializing | ComponentStatus::Refreshing) => true,
                Some(ComponentStatus::Error(Some(message))) => {
                    is_recovery_gate_error(&message, gate_error)
                        || self
                            .cleared_read_errors
                            .iter()
                            .any(|cleared| is_recovery_gate_error(&message, cleared))
                        || (!current.error_during_recovery
                            && self.prior_recovery_error.as_deref() == Some(message.as_str()))
                }
                _ => false,
            }
        });
        let publish = current.pending_ready || replay_ready;
        hold.recovering.remove(self.table);
        if publish {
            if let Some(pending) = &mut hold.warmup {
                pending.insert(self.table.clone());
            } else {
                self.status
                    .apply_dataset_status_now(self.table, ComponentStatus::Ready);
            }
        }
    }
}

/// Which instance writes a shared acceleration, by instance ID; `None` while
/// it is not known.
pub type DatasetWriter = tokio::sync::watch::Receiver<Option<Arc<str>>>;

/// What [`RuntimeStatus::dataset_writer`] knows about a dataset's writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriterKnown {
    /// The acceleration is shared through a location; the writer's instance
    /// ID when it is known.
    Shared(Option<String>),
    /// This instance serves the copy of an acceleration at this address.
    ReadReplica(Arc<str>),
    /// This instance alone writes the dataset.
    NotShared,
    /// The dataset's acceleration is not built yet, so whether it is shared,
    /// and with which writer, is not known.
    Unknown,
}

/// The dataset or view of a `dataset:` or `view:` status entry, named by `key`
/// without its prefix. An entry made only by a wait has no recorded reference;
/// its key is read back with its identifiers as written.
fn table_of_entry(key: &str, state: &ComponentState) -> TableReference {
    state
        .table
        .clone()
        .unwrap_or_else(|| TableReference::parse_str_normalized(key, true))
}

/// Why a dataset on a replicated location remains initializing.
#[must_use]
pub fn dataset_waiting_for_arrival_message(dataset: &str, location: &str) -> String {
    format!(
        "Dataset '{dataset}' (cayenne) has not arrived in '{location}' yet. Check that replication into this location is running; the instance retries."
    )
}

/// Refusal of a refresh sent to a dataset served from a copy.
#[must_use]
pub fn read_replica_refresh_message(dataset: &str, recorded_address: &str) -> String {
    format!(
        "Failed to refresh dataset '{dataset}' (cayenne): this instance is a read replica of '{recorded_address}' and does not refresh datasets. Refresh it on the deployment that writes that location."
    )
}

/// Refusal of a write sent to a dataset served from a copy.
#[must_use]
pub fn read_replica_write_message(dataset: &str, recorded_address: &str) -> String {
    format!(
        "Failed to write to dataset '{dataset}' (cayenne): this instance is a read replica of '{recorded_address}' and does not write to datasets. Write to it on the deployment that writes that location."
    )
}

/// The refusal of a write (a SQL write or a push-CDC request) sent to an
/// instance that does not write `dataset`'s shared acceleration. `writer` is
/// the instance ID of the one that does, `None` while it is not known. Only
/// Cayenne shares an acceleration between instances.
#[must_use]
pub fn write_refused_off_writer_message(dataset: &str, writer: Option<&str>) -> String {
    let (writes_it, send_to) = match writer {
        Some(writer) => (
            format!("instance '{writer}' writes it"),
            format!("instance '{writer}'"),
        ),
        None => (
            "another Spice instance writes it".to_string(),
            "the instance that writes it".to_string(),
        ),
    };
    format!(
        "Failed to write dataset '{dataset}' (cayenne): {writes_it}, so this instance accepts no change to it and nothing was changed. Send the write to {send_to}; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The refusal of a write that this instance stopped while it ran, because
/// another instance now writes `dataset`'s shared acceleration. Unlike
/// [`write_refused_off_writer_message`] it cannot say that nothing changed: a
/// write that commits in parts keeps the parts committed before it stopped.
#[must_use]
pub fn write_stopped_off_writer_message(dataset: &str, writer: Option<&str>) -> String {
    let (writes_it, send_to) = match writer {
        Some(writer) => (
            format!("instance '{writer}' writes it now"),
            format!("instance '{writer}'"),
        ),
        None => (
            "another Spice instance writes it now".to_string(),
            "the instance that writes it".to_string(),
        ),
    };
    format!(
        "Failed to write dataset '{dataset}' (cayenne): {writes_it}, so this instance stopped the write. A write that commits in parts, such as a long streaming insert, keeps the parts it committed before it stopped. Check the dataset on {send_to} before you send the write there; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// The refusal of a write that this instance stopped while it ran, because it
/// can no longer confirm that it writes `dataset`'s shared acceleration, while
/// no other instance is named its writer yet: it is handing the dataset over,
/// or could not renew its claim in time. Like
/// [`write_stopped_off_writer_message`], it does not ask for a retry, which
/// would repeat the parts already committed.
#[must_use]
pub fn write_stopped_unconfirmed_writer_message(dataset: &str) -> String {
    format!(
        "Failed to write dataset '{dataset}' (cayenne): this instance stopped the write because it can no longer confirm that it writes the dataset: it is handing the dataset to another Spice instance, or it could not reach the dataset's state location in time. A write that commits in parts, such as a long streaming insert, keeps the parts it committed before it stopped. Check the dataset before you send the write again; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
    )
}

/// What [`RuntimeStatus`] records for a dataset whose acceleration is built.
#[derive(Clone, Debug)]
enum WriterEntry {
    Shared(DatasetWriter),
    ReadReplica {
        recorded_address: Arc<str>,
        waiting_message: Option<String>,
    },
    NotShared,
}

/// Status of the outbound Spice Cloud management connection.
///
/// Recorded for diagnostics and tests. Not part of [`RuntimeStatus::is_ready`]:
/// query serving must stay up if Cloud export fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManagementConnectionStatus {
    pub status: ComponentStatus,
    pub endpoint: String,
}

impl Default for RuntimeStatus {
    fn default() -> Self {
        Self {
            statuses: Arc::new(RwLock::new(HashMap::new())),
            ever_ready_components: Arc::new(RwLock::new(HashSet::new())),
            failed_before_first_ready: Arc::new(RwLock::new(HashSet::new())),
            dataset_freshness: Arc::new(RwLock::new(HashMap::new())),
            dataset_refresh_sources: Arc::new(RwLock::new(HashMap::new())),
            dataset_writers: Arc::new(RwLock::new(HashMap::new())),
            is_shutdown: Arc::new(AtomicBool::new(false)),
            ready_state: Arc::new(RwLock::new(RuntimeReadyState::default())),
            shutdown_token: CancellationToken::new(),
            dataset_ready_hold: Arc::default(),
            components_pending: Arc::new(AtomicBool::new(false)),
            management: Arc::new(RwLock::new(None)),
            changes_decode_degraded: Arc::new(RwLock::new(HashSet::new())),
        }
    }
}

impl RuntimeStatus {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set_ready_state(&self, ready_state: RuntimeReadyState) {
        let mut configured_ready_state = self
            .ready_state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *configured_ready_state = ready_state;
    }

    #[must_use]
    pub fn is_shutdown(&self) -> bool {
        self.is_shutdown.load(Ordering::SeqCst)
    }

    /// Updates the status of a component (by its full `kind:name` key) and tracks
    /// if it has ever been ready.
    pub fn update_component_status(&self, component_name: &str, status: ComponentStatus) {
        self.set_component_status(component_name, status, None);
    }

    /// [`Self::update_component_status`], recording the dataset or view the
    /// entry is for when `table` is given.
    #[expect(clippy::needless_pass_by_value)]
    fn set_component_status(
        &self,
        component_name: &str,
        status: ComponentStatus,
        table: Option<TableReference>,
    ) {
        let mut statuses = self
            .statuses
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        match statuses.entry(component_name.to_string()) {
            Entry::Occupied(mut e) => {
                let state = e.get_mut();
                state.status = status.clone();
                if table.is_some() {
                    state.table = table;
                }
                if let Some(tx) = &state.notifier {
                    // send_replace stores the new value even when no receivers exist.
                    tx.send_replace(status.clone());
                }
            }
            Entry::Vacant(e) => {
                e.insert(ComponentState {
                    status: status.clone(),
                    notifier: None,
                    table,
                });
            }
        }

        drop(statuses);

        if status == ComponentStatus::Ready {
            self.ever_ready_components
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(component_name.to_string());
            self.failed_before_first_ready
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(component_name);
        } else if matches!(status, ComponentStatus::Error(_)) {
            // Lock order: `ever_ready_components` then `failed_before_first_ready`,
            // matching [`Self::is_ready_with`].
            let ever_ready = self
                .ever_ready_components
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !ever_ready.contains(component_name) {
                drop(ever_ready);
                self.failed_before_first_ready
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert(component_name.to_string());
            }
        }
    }

    /// Records the outbound Spice Cloud management connection.
    ///
    /// Does not register a readiness component. A failed export must not take
    /// `/v1/ready` down.
    pub fn update_management(&self, status: ComponentStatus, endpoint: impl Into<String>) {
        *self
            .management
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some(ManagementConnectionStatus {
                status,
                endpoint: endpoint.into(),
            });
    }

    /// Returns the Spice Cloud management connection when one has been recorded.
    #[must_use]
    pub fn management_connection(&self) -> Option<ManagementConnectionStatus> {
        self.management
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn update_catalog(&self, catalog_name: impl Into<String>, status: ComponentStatus) {
        let catalog_name = catalog_name.into();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("catalog:{catalog_name}"), status);
        runtime_metrics::catalogs::STATUS
            .record(metric_value, &[KeyValue::new("catalog", catalog_name)]);
    }

    /// Records when `dataset`'s last successful refresh completed.
    pub fn record_dataset_last_refresh(&self, dataset: &TableReference, at: std::time::SystemTime) {
        self.dataset_freshness
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(dataset.to_string())
            .or_default()
            .last_refresh = Some(at);
    }

    /// Records when `dataset`'s next scheduled refresh is due.
    pub fn record_dataset_next_refresh(&self, dataset: &TableReference, at: std::time::SystemTime) {
        self.dataset_freshness
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(dataset.to_string())
            .or_default()
            .next_refresh = Some(at);
    }

    /// Forgets when `dataset`'s next refresh is due, for a refresh that has run
    /// without one being scheduled after it.
    pub fn clear_dataset_next_refresh(&self, dataset: &TableReference) {
        if let Some(freshness) = self
            .dataset_freshness
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(&dataset.to_string())
        {
            freshness.next_refresh = None;
        }
    }

    /// Associates a synchronized dataset with the refresher that schedules it.
    pub fn record_dataset_refresh_source(&self, child: &TableReference, parent: &TableReference) {
        self.dataset_refresh_sources
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(child.clone(), parent.clone());
    }

    /// Resolves the active scheduler through synchronized parents. A cycle has
    /// no authoritative scheduler and returns `None`.
    #[must_use]
    pub fn dataset_refresh_source(&self, dataset: &TableReference) -> Option<TableReference> {
        let sources = self
            .dataset_refresh_sources
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut source = dataset.clone();
        for _ in 0..=sources.len() {
            let Some(parent) = sources.get(&source) else {
                return Some(source);
            };
            source = parent.clone();
        }
        None
    }

    /// Follow which instance writes `dataset`'s acceleration, shared with other
    /// instances through one location: `writer` holds its instance ID, `None`
    /// while it is not known.
    pub fn set_dataset_writer(&self, dataset: &TableReference, writer: DatasetWriter) {
        self.dataset_writers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(dataset.clone(), WriterEntry::Shared(writer));
    }

    /// Record that the dataset is served from a replicated copy.
    pub fn set_dataset_read_replica(
        &self,
        dataset: &TableReference,
        recorded_address: Arc<str>,
        waiting_message: Option<String>,
    ) {
        self.dataset_writers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                dataset.clone(),
                WriterEntry::ReadReplica {
                    recorded_address,
                    waiting_message,
                },
            );
    }

    /// The loading reason for a dataset waiting for its table to arrive.
    #[must_use]
    pub fn dataset_waiting_for_arrival(&self, dataset: &TableReference) -> Option<String> {
        match self
            .dataset_writers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(dataset)
        {
            Some(WriterEntry::ReadReplica {
                waiting_message, ..
            }) => waiting_message.clone(),
            _ => None,
        }
    }

    /// The recorded writer address for a dataset on a replicated copy.
    #[must_use]
    pub fn dataset_read_replica(&self, dataset: &TableReference) -> Option<Arc<str>> {
        let writers = self
            .dataset_writers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = writers.get(dataset).or_else(|| {
            let schema = dataset.schema().unwrap_or("public");
            if dataset.catalog().is_some_and(|catalog| catalog != "spice") {
                return None;
            }
            writers
                .get(&TableReference::partial(schema, dataset.table()))
                .or_else(|| {
                    (schema == "public")
                        .then(|| writers.get(&TableReference::bare(dataset.table())))
                        .flatten()
                })
        });
        match entry {
            Some(WriterEntry::ReadReplica {
                recorded_address, ..
            }) => Some(Arc::clone(recorded_address)),
            _ => None,
        }
    }

    /// Note that `dataset`'s acceleration is not shared with other instances,
    /// so this instance alone writes it.
    pub fn set_dataset_not_shared(&self, dataset: &TableReference) {
        self.dataset_writers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(dataset.clone(), WriterEntry::NotShared);
    }

    /// Which instance writes `dataset`'s acceleration: [`WriterKnown::Shared`]
    /// for one shared through a location, with the writer when it is known;
    /// [`WriterKnown::NotShared`] for one this instance alone writes; and
    /// [`WriterKnown::Unknown`] before its acceleration is built, when whether
    /// it is shared is not known yet.
    #[must_use]
    pub fn dataset_writer(&self, dataset: &TableReference) -> WriterKnown {
        match self
            .dataset_writers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(dataset)
        {
            Some(WriterEntry::Shared(writer)) => {
                WriterKnown::Shared(writer.borrow().as_deref().map(str::to_string))
            }
            Some(WriterEntry::NotShared) => WriterKnown::NotShared,
            Some(WriterEntry::ReadReplica {
                recorded_address, ..
            }) => WriterKnown::ReadReplica(Arc::clone(recorded_address)),
            None => WriterKnown::Unknown,
        }
    }

    /// Forgets `dataset`'s refresh times, when it is unloaded, so a dataset later
    /// registered under the same name starts from its own.
    pub fn remove_dataset_freshness(&self, dataset: &TableReference) {
        self.dataset_writers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(dataset);
        self.dataset_refresh_sources
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(dataset);
        self.dataset_freshness
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&dataset.to_string());
    }

    /// When `dataset` was last refreshed and when its next scheduled refresh is due,
    /// as far as recorded.
    #[must_use]
    pub fn dataset_freshness(&self, dataset: &TableReference) -> DatasetFreshness {
        self.dataset_freshness
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&dataset.to_string())
            .copied()
            .unwrap_or_default()
    }

    /// Keep a refresh of this dataset from publishing readiness before
    /// registration has replayed the dataset's acknowledged writes.
    pub fn begin_dataset_recovery<'a>(&'a self, table: &'a TableReference) -> DatasetRecovery<'a> {
        let owner = Arc::new(());
        let mut hold = self
            .dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (prior_replay_failure, previous_ready) = hold
            .recovering
            .get(table)
            .map_or((None, false), |previous| {
                (previous.failed_replay.clone(), previous.pending_ready)
            });
        let prior_recovery_error = prior_replay_failure.as_deref().and_then(|failure| {
            match self.get_dataset_status(table) {
                Some(ComponentStatus::Error(Some(message)))
                    if message == failure || is_unreadable_ingest_log_error(table, &message) =>
                {
                    Some(message)
                }
                _ => None,
            }
        });
        // A preloaded table can finish its refresh before registration.
        // Return that readiness to warmup once recovery completes.
        let warmup_ready = hold
            .warmup
            .as_mut()
            .is_some_and(|pending| pending.remove(table));
        let ready = previous_ready || warmup_ready;
        hold.recovering.insert(
            table.clone(),
            RecoveryHold {
                owner: Arc::clone(&owner),
                pending_ready: ready,
                failed_replay: prior_replay_failure,
                error_during_recovery: false,
            },
        );
        DatasetRecovery {
            status: self,
            table,
            owner,
            finished: false,
            replay_gate_error: None,
            cleared_read_errors: Vec::new(),
            prior_recovery_error,
        }
    }

    /// Whether registration still owes replay for the installed dataset.
    #[must_use]
    pub fn dataset_recovery_pending(&self, dataset: &TableReference) -> bool {
        self.dataset_ready_hold
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recovering
            .contains_key(dataset)
    }

    /// A new registration without an ingest log supersedes any failed
    /// recovery for this name. Never publish the previous table's refresh.
    pub fn clear_dataset_recovery(&self, dataset: &TableReference) {
        self.dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .recovering
            .remove(dataset);
    }

    pub fn update_dataset(&self, dataset: &TableReference, status: ComponentStatus) {
        let mut hold = self
            .dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(
            status,
            ComponentStatus::Disabled | ComponentStatus::ShuttingDown
        ) {
            hold.recovering.remove(dataset);
        } else if let Some(recovery) = hold.recovering.get_mut(dataset) {
            recovery.pending_ready = status == ComponentStatus::Ready;
            if matches!(&status, ComponentStatus::Error(_)) {
                recovery.error_during_recovery = true;
            }
            if recovery.pending_ready {
                return;
            }
        }
        if let Some(pending) = &mut hold.warmup {
            if status == ComponentStatus::Ready {
                pending.insert(dataset.clone());
                return;
            }
            pending.remove(dataset);
        }
        self.apply_dataset_status_now(dataset, status);
    }

    /// Keep the runtime not ready until [`Self::release_ready_for_components`].
    ///
    /// Call before anything can ask for readiness and before the components have a status. The
    /// statuses themselves are not held back.
    pub fn hold_ready_for_components(&self) {
        self.components_pending.store(true, Ordering::SeqCst);
    }

    /// Every component has a status, so readiness follows from the statuses. No-op if not holding.
    pub fn release_ready_for_components(&self) {
        self.components_pending.store(false, Ordering::SeqCst);
    }

    /// Hold dataset `Ready` until [`Self::release_dataset_ready`].
    ///
    /// Call before any dataset can become ready. `Ready` updates are remembered
    /// and applied on release; other statuses still apply immediately.
    pub fn hold_dataset_ready(&self) {
        self.dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .warmup = Some(HashSet::new());
    }

    /// Apply every held dataset `Ready` and stop holding. No-op if not holding.
    ///
    /// A dataset whose last update was not `Ready` (error, disabled, …) is not
    /// in the pending set and is left as-is.
    ///
    /// Pending `Ready` values are applied while still holding
    /// [`Self::dataset_ready_hold`]'s write lock so a concurrent non-Ready
    /// update cannot land between `take()` and replay (and then be overwritten
    /// by a stale Ready). Concurrent writers block until replay finishes.
    pub fn release_dataset_ready(&self) {
        let mut hold = self
            .dataset_ready_hold
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(pending) = hold.warmup.take() else {
            return;
        };
        for dataset in pending {
            self.apply_dataset_status_now(&dataset, ComponentStatus::Ready);
        }
    }

    /// Apply a dataset status without consulting [`Self::dataset_ready_hold`].
    fn apply_dataset_status_now(&self, dataset: &TableReference, status: ComponentStatus) {
        if status == ComponentStatus::Ready && self.is_changes_decode_degraded(dataset) {
            return;
        }
        let ds_name = dataset.to_string();
        let metric_value = status.discriminant();
        self.set_component_status(&format!("dataset:{ds_name}"), status, Some(dataset.clone()));
        runtime_metrics::datasets::STATUS
            .record(metric_value, &[KeyValue::new("dataset", ds_name)]);
    }

    /// Record that `dataset` skipped a CDC change event that could not be decoded.
    ///
    /// Sets dataset status to [`ComponentStatus::Error`] with `message` (which must
    /// not contain payload or field values) and ignores later `Ready` updates until
    /// [`Self::clear_changes_decode_degraded`].
    pub fn mark_changes_decode_degraded(&self, dataset: &TableReference, message: String) {
        self.changes_decode_degraded
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(dataset.to_string());
        self.update_dataset(dataset, ComponentStatus::error_with_message(message));
    }

    /// Allow `dataset` to become [`ComponentStatus::Ready`] again after a successful
    /// full refresh, snapshot load, or equivalent resnapshot. Does not set `Ready`;
    /// the caller does that after this returns.
    pub fn clear_changes_decode_degraded(&self, dataset: &TableReference) {
        self.changes_decode_degraded
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&dataset.to_string());
    }

    /// Whether `dataset` is holding a sticky CDC decode-error condition.
    #[must_use]
    pub fn is_changes_decode_degraded(&self, dataset: &TableReference) -> bool {
        self.changes_decode_degraded
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&dataset.to_string())
    }

    pub fn update_model(&self, model_name: &str, status: ComponentStatus) {
        let model_name = model_name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("model:{model_name}"), status);
        runtime_metrics::models::STATUS.record(metric_value, &[KeyValue::new("model", model_name)]);
    }

    pub fn update_tool(&self, tool_name: &str, status: ComponentStatus) {
        let tool_name = tool_name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("tool:{tool_name}"), status);
        runtime_metrics::tools::STATUS.record(metric_value, &[KeyValue::new("tool", tool_name)]);
    }

    pub fn update_tool_catalog(&self, catalog_name: &str, status: ComponentStatus) {
        let name = catalog_name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("tool_catalog:{name}"), status);
        runtime_metrics::tools::STATUS.record(metric_value, &[KeyValue::new("tool_catalog", name)]);
    }

    pub fn update_llm(&self, model_name: &str, status: ComponentStatus) {
        let model_name = model_name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("llm:{model_name}"), status);
        runtime_metrics::llms::STATUS.record(metric_value, &[KeyValue::new("model", model_name)]);
    }

    pub fn update_embedding(&self, model_name: &str, status: ComponentStatus) {
        let model_name = model_name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("embedding:{model_name}"), status);
        runtime_metrics::embeddings::STATUS
            .record(metric_value, &[KeyValue::new("model", model_name)]);
    }

    pub fn update_reranker(&self, model_name: &str, status: ComponentStatus) {
        let model_name = model_name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("reranker:{model_name}"), status);
        runtime_metrics::rerankers::STATUS
            .record(metric_value, &[KeyValue::new("model", model_name)]);
    }
    pub fn update_view(&self, view: &TableReference, status: ComponentStatus) {
        let view_name = view.to_string();
        let metric_value = status.discriminant();
        self.set_component_status(&format!("view:{view_name}"), status, Some(view.clone()));
        runtime_metrics::views::STATUS.record(metric_value, &[KeyValue::new("view", view_name)]);
    }

    /// Update the status of a worker
    pub fn update_worker(&self, name: &str, status: ComponentStatus) {
        let worker_name = name.to_string();
        let metric_value = status.discriminant();
        self.update_component_status(&format!("worker:{worker_name}"), status);
        runtime_metrics::workers::STATUS
            .record(metric_value, &[KeyValue::new("worker", worker_name)]);
    }

    /// Update the status of a cluster node
    pub fn update_cluster(&self, node_name: &str, status: ComponentStatus) {
        let cluster_node_name = node_name.to_string();

        // Record cluster node status metric
        // Map ComponentStatus to cluster status values: 0=Unknown, 1=Healthy, 2=Unhealthy, 3=Draining
        let status_value = match &status {
            ComponentStatus::Initializing | ComponentStatus::NotLoaded => 0,
            ComponentStatus::Ready | ComponentStatus::Refreshing => 1, // Refreshing is still healthy
            ComponentStatus::Disabled | ComponentStatus::Error(_) => 2,
            ComponentStatus::ShuttingDown => 3, // Draining
        };

        self.update_component_status(&format!("cluster:{cluster_node_name}"), status);
        runtime_metrics::cluster::set_node_status(&cluster_node_name, node_name, status_value);
    }

    /// Get the status of a worker
    #[must_use]
    pub fn worker_status(&self, name: &str) -> Option<ComponentStatus> {
        let full_name = format!("worker:{name}");
        self.get_component_status(&full_name)
    }

    /// Checks if all registered components have been ready at least once and the runtime is not shutting down.
    ///
    /// This function returns `true` if all components that have ever been registered
    /// have reached the `Ready` state at least once.
    /// A later failure does not revoke readiness, but installing a replacement
    /// dataset that owes replay suspends it until recovery completes.
    ///
    /// This is intentionally conservative - in the accelerated datasets case, we can
    /// continue to serve data from the acceleration layer even if the source dataset
    /// is in an error state.
    ///
    /// Returns `false` if:
    /// - No components have been registered yet.
    /// - The components are still being registered ([`Self::hold_ready_for_components`]).
    /// - There are one or more registered components that have never been in the `Ready` state.
    /// - A newly installed dataset still has to recover its acknowledged writes.
    /// - The runtime is in the process of shutting down.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.is_ready_with(UnhealthyComponents::Block)
    }

    /// Like [`Self::is_ready`], but a component currently in `Error` does not
    /// hold readiness back under `OnLoad`: the runtime counts as ready once
    /// every other component has been ready at least once, so a single failed
    /// dataset no longer keeps the whole runtime out of service.
    ///
    /// A component that has never been ready and has failed at least once stays
    /// in that unhealthy bucket until its first `Ready`, including while a retry
    /// puts it in `Refreshing` or `Initializing`. A component still on its first
    /// load (`Initializing`, or `Refreshing` before any failure) still blocks.
    /// Under `OnRegistration`, an incomplete takeover can be tolerated only
    /// when another dataset is available. An ordinary load error already
    /// counts as ready enough in this mode.
    ///
    /// One guard: under `OnLoad`, when the Spicepod has at least one (non-disabled)
    /// dataset and every dataset is unhealthy in this sense (`Error`, or retrying
    /// after a failure before first ready), the runtime stays not ready, so
    /// a runtime with nothing to serve is never routed to. A partly broken
    /// runtime serves.
    ///
    /// Backs `GET /v1/ready?allow_unhealthy=true`, which an orchestrator can use
    /// as its readiness probe to route traffic to the healthy components of a
    /// runtime whose load has settled with some components failed, while
    /// `GET /v1/ready` keeps reporting full readiness. The user-visible component
    /// status is unchanged: this decision is only for that probe.
    #[must_use]
    pub fn is_ready_allowing_unhealthy(&self) -> bool {
        self.is_ready_with(UnhealthyComponents::Allow)
    }

    /// Whether scheduled work, such as a SQL worker, may run: every component has been
    /// `Ready` at least once ([`Self::is_ready`], which stays true after a component fails),
    /// or every component not in `Error` has, unless every dataset is in `Error`
    /// ([`Self::is_ready_allowing_unhealthy`]), since a component that failed before it loaded
    /// may never load.
    #[must_use]
    pub fn is_ready_for_scheduled_work(&self) -> bool {
        self.is_ready() || self.is_ready_allowing_unhealthy()
    }

    fn is_ready_with(&self, unhealthy: UnhealthyComponents) -> bool {
        if self.is_shutdown() || self.components_pending.load(Ordering::SeqCst) {
            return false;
        }

        // Warmup (and similar) holds Ready until release; `/v1/ready` must stay
        // false for both OnLoad and OnRegistration while that hold is active.
        let hold = self
            .dataset_ready_hold
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A predecessor's Ready cannot cover an incomplete takeover. Keep
        // the opt-in probe available for other, healthy datasets.
        if hold.warmup.is_some()
            || (unhealthy == UnhealthyComponents::Block && !hold.recovering.is_empty())
        {
            return false;
        }

        let ready_state = *self
            .ready_state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let statuses = match self.statuses.read() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        if statuses.is_empty() {
            return false; // No components registered yet
        }

        // The runtime's own metrics and task history stay Ready during
        // takeover. Only a different, serving dataset can make the opt-in
        // probe useful while this instance owes replay.
        if !hold.recovering.is_empty()
            && !statuses.iter().any(|(key, state)| {
                key.starts_with("dataset:")
                    && state.status == ComponentStatus::Ready
                    && state.table.as_ref().is_some_and(|table| {
                        !matches!(
                            (table.catalog(), table.schema()),
                            (
                                None | Some("spice"),
                                Some("runtime" | "metadata" | "eval" | "scp")
                            )
                        ) && !hold.recovering.contains_key(table)
                    })
            })
        {
            return false;
        }

        match ready_state {
            RuntimeReadyState::OnLoad => {
                let ever_ready = match self.ever_ready_components.read() {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                };
                let failed_before_first_ready = match self.failed_before_first_ready.read() {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                };

                // Tolerating failed components must not report a runtime ready when it has
                // nothing to serve: if the Spicepod has datasets and every one of them is
                // failed, or retrying after a failure before first ready, stay not ready.
                if unhealthy == UnhealthyComponents::Allow {
                    let mut datasets = statuses
                        .iter()
                        .filter(|(component, state)| {
                            component.starts_with("dataset:")
                                && !matches!(state.status, ComponentStatus::Disabled)
                        })
                        .peekable();
                    if datasets.peek().is_some()
                        && datasets.all(|(component, state)| {
                            Self::is_unhealthy_for_allow(
                                component,
                                state,
                                &failed_before_first_ready,
                            )
                        })
                    {
                        return false;
                    }
                }

                // OnLoad readiness: a component counts as ready if it has been ready at least once.
                // All registered components must appear in the ever-ready set before we report ready,
                // except disabled ones: a component removed from the Spicepod never loads.
                statuses
                    .iter()
                    .filter(|(_, state)| !matches!(state.status, ComponentStatus::Disabled))
                    .filter(|(component, state)| {
                        unhealthy == UnhealthyComponents::Block
                            || !Self::is_unhealthy_for_allow(
                                component,
                                state,
                                &failed_before_first_ready,
                            )
                    })
                    .all(|(component, _)| ever_ready.contains(component))
            }
            // OnRegistration readiness: treat Error/Disabled/Initializing as ready-enough.
            // Only components in ShuttingDown state block overall readiness.
            RuntimeReadyState::OnRegistration => {
                let writers = self
                    .dataset_writers
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                statuses.values().all(|state| match &state.status {
                    ComponentStatus::ShuttingDown => false,
                    ComponentStatus::Initializing => !state.table.as_ref().is_some_and(|table| {
                        matches!(writers.get(table), Some(WriterEntry::ReadReplica { .. }))
                    }),
                    _ => true,
                })
            }
        }
    }

    /// Unhealthy for `allow_unhealthy`: currently `Error`, or never ready and
    /// already failed at least once (a retry in `Refreshing`/`Initializing`).
    /// `Ready` is never skipped. User-visible status is not this classification.
    #[must_use]
    fn is_unhealthy_for_allow(
        component: &str,
        state: &ComponentState,
        failed_before_first_ready: &HashSet<String>,
    ) -> bool {
        match state.status {
            ComponentStatus::Error(_) => true,
            ComponentStatus::Ready => false,
            _ => failed_before_first_ready.contains(component),
        }
    }

    /// Returns the status of all registered components.
    #[must_use]
    pub fn get_all_statuses(&self) -> HashMap<String, ComponentStatus> {
        let statuses = match self.statuses.read() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        statuses
            .iter()
            .map(|(k, state)| (k.clone(), state.status.clone()))
            .collect()
    }

    /// Returns the status of all registered models.
    ///
    /// Keys are the `model_name`, not the format from [`RuntimeStatus::get_all_statuses`] (i.e. `model:<model_name>`).
    #[must_use]
    pub fn get_model_statuses(&self) -> HashMap<String, ComponentStatus> {
        self.get_statuses_of_prefix("model:", |name, _| name.to_string())
    }

    /// Returns the status of all registered catalogs.
    #[must_use]
    pub fn get_catalog_statuses(&self) -> HashMap<String, ComponentStatus> {
        self.get_statuses_of_prefix("catalog:", |name, _| name.to_string())
    }

    /// Returns the status of all registered datasets.
    #[must_use]
    pub fn get_dataset_statuses(&self) -> HashMap<TableReference, ComponentStatus> {
        self.get_statuses_of_prefix("dataset:", table_of_entry)
    }

    /// Returns the current status of a single dataset, if registered.
    #[must_use]
    pub fn get_dataset_status(&self, dataset: &TableReference) -> Option<ComponentStatus> {
        self.get_component_status(&format!("dataset:{dataset}"))
    }

    /// Dataset keys that are `Ready` now, or that have a `Ready` update held
    /// for later apply (results-cache warmup).
    ///
    /// While [`Self::hold_dataset_ready`] is active, [`Self::update_dataset`]
    /// of `Ready` does not change [`Self::get_dataset_status`]. Callers that
    /// must learn "the cluster has marked this dataset ready" — for example
    /// warmup on a scheduler waiting for `PartitionsLoaded` — have to look
    /// here, not at the visible status.
    #[must_use]
    pub fn dataset_ready_or_held_keys(&self) -> Vec<TableReference> {
        let mut keys: HashSet<TableReference> = self
            .get_dataset_statuses()
            .into_iter()
            .filter(|(_, status)| matches!(status, ComponentStatus::Ready))
            .map(|(key, _)| key)
            .collect();
        let hold = self
            .dataset_ready_hold
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(pending) = hold.warmup.as_ref() {
            keys.extend(pending.iter().cloned());
        }
        keys.into_iter().collect()
    }

    /// Whether this dataset is `Ready`, or has a held `Ready` update.
    ///
    /// Compares the registered key as stored. Callers that may hold a
    /// catalog-qualified name for a bare registered dataset must resolve both
    /// sides (see `evaluate_table_readiness` in the runtime crate).
    #[must_use]
    pub fn dataset_ready_is_held_or_applied(&self, dataset: &TableReference) -> bool {
        self.dataset_ready_or_held_keys()
            .iter()
            .any(|key| key == dataset)
    }

    /// Returns the current status of a single model, if registered.
    #[must_use]
    pub fn get_model_status(&self, model_name: &str) -> Option<ComponentStatus> {
        self.get_component_status(&format!("model:{model_name}"))
    }

    /// Returns the current status of a single embedding model, if registered.
    #[must_use]
    pub fn get_embedding_status(&self, model_name: &str) -> Option<ComponentStatus> {
        self.get_component_status(&format!("embedding:{model_name}"))
    }

    /// Explains why the configured model `model_name` is missing from the store that serves it,
    /// or `None` when its status gives no better explanation than "not found". See
    /// [`unavailable_model_message`].
    #[must_use]
    pub fn unavailable_model_reason(&self, model_name: &str) -> Option<String> {
        unavailable_model_message(model_name, self.get_model_status(model_name))
    }

    /// The embedding-model counterpart of [`RuntimeStatus::unavailable_model_reason`].
    #[must_use]
    pub fn unavailable_embedding_reason(&self, model_name: &str) -> Option<String> {
        unavailable_model_message(model_name, self.get_embedding_status(model_name))
    }

    /// Returns `true` if the dataset has reported `Ready` at least once since it was
    /// registered. A refresh task reports `Refreshing` from the moment a load starts,
    /// including the first one, so this is what tells a refresh of loaded data apart
    /// from a first load that is still filling the dataset.
    #[must_use]
    pub fn has_dataset_ever_been_ready(&self, dataset: &TableReference) -> bool {
        self.has_component_ever_been_ready(&format!("dataset:{dataset}"))
    }

    fn has_component_ever_been_ready(&self, component_name: &str) -> bool {
        self.ever_ready_components
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(component_name)
    }

    /// Returns the status of all registered views.
    #[must_use]
    pub fn get_view_statuses(&self) -> HashMap<TableReference, ComponentStatus> {
        self.get_statuses_of_prefix("view:", table_of_entry)
    }

    /// Returns the status of all registered workers.
    #[must_use]
    pub fn get_worker_statuses(&self) -> HashMap<String, ComponentStatus> {
        self.get_statuses_of_prefix("worker:", |name, _| name.to_string())
    }

    #[must_use]
    fn get_statuses_of_prefix<S>(
        &self,
        prefix: &'static str,
        key: impl Fn(&str, &ComponentState) -> S,
    ) -> HashMap<S, ComponentStatus>
    where
        S: Eq + std::hash::Hash,
    {
        let statuses = match self.statuses.read() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        statuses
            .iter()
            .filter_map(|(k, state)| {
                k.strip_prefix(prefix)
                    .map(|name| (key(name, state), state.status.clone()))
            })
            .collect()
    }

    /// Sets the runtime to the shutting down state.
    pub fn mark_shutdown(&self) {
        self.is_shutdown.store(true, Ordering::SeqCst);
        self.shutdown_token.cancel();
    }

    /// Returns a child of the shutdown cancellation token.
    ///
    /// The returned token is cancelled when the runtime shuts down (via
    /// `mark_shutdown`), but calling `cancel()` on it will **not** cancel
    /// the runtime's own token. This preserves the invariant that only
    /// `mark_shutdown` triggers a runtime-wide shutdown.
    ///
    /// Use `token.cancelled()` in `tokio::select!` to make async operations
    /// (e.g. backoff sleeps) immediately interruptible on shutdown.
    #[must_use]
    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown_token.child_token()
    }

    /// Returns the status of a specific component by its full name.
    #[must_use]
    pub fn get_component_status(&self, component_name: &str) -> Option<ComponentStatus> {
        let statuses = self
            .statuses
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        statuses
            .get(component_name)
            .map(|state| state.status.clone())
    }

    /// Gets or creates a notifier for a component, returning a receiver to watch for status changes.
    fn get_or_create_notifier(&self, component_name: &str) -> watch::Receiver<ComponentStatus> {
        let mut statuses = self
            .statuses
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        match statuses.entry(component_name.to_string()) {
            Entry::Occupied(mut e) => {
                let state = e.get_mut();
                if let Some(tx) = &state.notifier {
                    tx.subscribe()
                } else {
                    let (tx, rx) = watch::channel(state.status.clone());
                    state.notifier = Some(tx);
                    rx
                }
            }
            Entry::Vacant(e) => {
                let (tx, rx) = watch::channel(ComponentStatus::Initializing);
                e.insert(ComponentState {
                    status: ComponentStatus::Initializing,
                    notifier: Some(tx),
                    table: None,
                });
                rx
            }
        }
    }

    /// Waits until a component's status satisfies `is_satisfied`, or the runtime
    /// starts shutting down — whichever happens first.
    async fn wait_for_component_status(
        &self,
        component_name: &str,
        is_satisfied: impl Fn(&ComponentStatus) -> bool,
    ) -> WaitOutcome {
        let mut receiver = self.get_or_create_notifier(component_name);

        loop {
            // Check the current value first, so an already-satisfied component
            // returns without awaiting anything.
            if is_satisfied(&receiver.borrow()) {
                return WaitOutcome::Reached;
            }

            // `mark_shutdown` cancels the shutdown token but does NOT close the
            // per-component watch channels — their senders live in the `statuses`
            // map, which the still-alive tracker owns and never removes from — so
            // without racing the token a component that never reaches its target
            // status parks this task forever. `watch::Receiver::changed` is
            // cancel-safe, so losing the race drops no status change.
            tokio::select! {
                changed = receiver.changed() => {
                    if changed.is_err() {
                        // The only sender was dropped, i.e. the tracker itself is
                        // gone: the awaited status can never arrive.
                        return WaitOutcome::ShuttingDown;
                    }
                }
                () = self.shutdown_token.cancelled() => return WaitOutcome::ShuttingDown,
            }
        }
    }

    /// Internal helper to wait for a component to become ready.
    async fn wait_for_component_ready(&self, component_name: &str) -> WaitOutcome {
        self.wait_for_component_status(component_name, |status| *status == ComponentStatus::Ready)
            .await
    }

    /// Waits for a component to leave the `Initializing` state — used by
    /// callers that only need the component registered, not fully ready.
    async fn wait_for_component_registered(&self, component_name: &str) -> WaitOutcome {
        self.wait_for_component_status(component_name, |status| {
            !matches!(status, ComponentStatus::Initializing)
        })
        .await
    }

    /// Waits for a dataset to become ready.
    pub async fn wait_for_dataset_ready(&self, dataset: &TableReference) -> WaitOutcome {
        let component_name = format!("dataset:{dataset}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a dataset's load to end, whether it became `Ready` or failed.
    pub async fn wait_for_dataset_loaded_or_failed(&self, dataset: &TableReference) -> WaitOutcome {
        let component_name = format!("dataset:{dataset}");
        self.wait_for_component_status(&component_name, |status| {
            matches!(status, ComponentStatus::Ready | ComponentStatus::Error(_))
        })
        .await
    }

    /// Waits for a dataset to be registered (any status other than
    /// `Initializing`). Useful when the caller only needs the table
    /// provider to exist, not for the dataset to be fully loaded — e.g.
    /// scheduler-side partition discovery, where waiting for `Ready`
    /// would deadlock because `Ready` is gated on executor data loads.
    pub async fn wait_for_dataset_registered(&self, dataset: &TableReference) -> WaitOutcome {
        let component_name = format!("dataset:{dataset}");
        self.wait_for_component_registered(&component_name).await
    }

    /// Waits for a model to become ready.
    pub async fn wait_for_model_ready(&self, model_name: &str) -> WaitOutcome {
        let component_name = format!("model:{model_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a catalog to become ready.
    pub async fn wait_for_catalog_ready(&self, catalog_name: &str) -> WaitOutcome {
        let component_name = format!("catalog:{catalog_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a tool to become ready.
    pub async fn wait_for_tool_ready(&self, tool_name: &str) -> WaitOutcome {
        let component_name = format!("tool:{tool_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a tool catalog to become ready.
    pub async fn wait_for_tool_catalog_ready(&self, catalog_name: &str) -> WaitOutcome {
        let component_name = format!("tool_catalog:{catalog_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for an LLM to become ready.
    pub async fn wait_for_llm_ready(&self, model_name: &str) -> WaitOutcome {
        let component_name = format!("llm:{model_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for an embedding model to become ready.
    pub async fn wait_for_embedding_ready(&self, model_name: &str) -> WaitOutcome {
        let component_name = format!("embedding:{model_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a view to become ready.
    pub async fn wait_for_view_ready(&self, view_name: &TableReference) -> WaitOutcome {
        let component_name = format!("view:{view_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a worker to become ready.
    pub async fn wait_for_worker_ready(&self, worker_name: &str) -> WaitOutcome {
        let component_name = format!("worker:{worker_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for a cluster node to become ready.
    pub async fn wait_for_cluster_ready(&self, node_name: &str) -> WaitOutcome {
        let component_name = format!("cluster:{node_name}");
        self.wait_for_component_ready(&component_name).await
    }

    /// Waits for the entire runtime to be ready (all registered components have been ready at least once).
    ///
    /// This polls the `is_ready()` status at a regular interval until the runtime is ready.
    /// If the runtime is already ready, this returns immediately.
    ///
    /// Returns [`WaitOutcome::ShuttingDown`] instead of polling forever once
    /// shutdown starts: `is_ready()` reports `false` for the rest of the process
    /// lifetime from that point, so the poll could never succeed.
    pub async fn wait_for_ready(&self) -> WaitOutcome {
        const POLL_INTERVAL: Duration = Duration::from_millis(100);
        loop {
            if self.is_ready() {
                return WaitOutcome::Reached;
            }
            tokio::select! {
                () = tokio::time::sleep(POLL_INTERVAL) => {}
                () = self.shutdown_token.cancelled() => return WaitOutcome::ShuttingDown,
            }
        }
    }
}

/// Explains why a configured model is absent from the store serving a request.
///
/// A model that failed to load, or has not finished loading, is never inserted into its serving
/// store, so a lookup miss alone reads as "no such model" and sends the user to check a name that
/// is correct. Returns `None` when `status` gives no better explanation, and the caller keeps its
/// own "not found" message.
#[must_use]
pub fn unavailable_model_message(
    model_id: &str,
    status: Option<ComponentStatus>,
) -> Option<String> {
    match status? {
        ComponentStatus::Error(Some(cause)) => Some(format!(
            "Model '{model_id}' failed to load, so it cannot serve requests. Cause: {cause}"
        )),
        ComponentStatus::Error(None) => Some(format!(
            "Model '{model_id}' failed to load, so it cannot serve requests. Check the Spice runtime logs for the cause."
        )),
        // `Refreshing` here is a reload: the model leaves its store before it is loaded again.
        ComponentStatus::Initializing
        | ComponentStatus::NotLoaded
        | ComponentStatus::Refreshing => Some(format!(
            "Model '{model_id}' is still loading. Retry once it is ready."
        )),
        ComponentStatus::Ready | ComponentStatus::Disabled | ComponentStatus::ShuttingDown => None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// Each dataset's and view's status is found under its own name, quoted
    /// names that hold capitals, dots, dashes or quotes included.
    #[test]
    fn statuses_are_found_under_each_name_as_written() {
        let status = RuntimeStatus::new();
        let names = [
            TableReference::bare("Mixed"),
            TableReference::bare("\"Mixed\""),
            TableReference::partial("Shop", "Events"),
            TableReference::bare("a.b"),
            TableReference::partial("shop", "my-table"),
            TableReference::bare("plain"),
        ];
        for name in &names {
            status.update_dataset(name, ComponentStatus::Refreshing);
            status.update_view(name, ComponentStatus::Refreshing);
        }
        let datasets = status.get_dataset_statuses();
        let views = status.get_view_statuses();
        assert_eq!(datasets.len(), names.len());
        assert_eq!(views.len(), names.len());
        for name in &names {
            assert_eq!(
                datasets.get(name),
                Some(&ComponentStatus::Refreshing),
                "dataset {name}"
            );
            assert_eq!(
                views.get(name),
                Some(&ComponentStatus::Refreshing),
                "view {name}"
            );
        }
    }

    #[test]
    fn waiting_for_arrival_message_names_the_dataset_and_location() {
        assert_eq!(
            dataset_waiting_for_arrival_message("orders", "s3://eu-bucket/spice"),
            "Dataset 'orders' (cayenne) has not arrived in 's3://eu-bucket/spice' yet. Check that replication into this location is running; the instance retries."
        );
    }

    #[test]
    fn read_replica_refusals_name_the_dataset_and_writer_location() {
        let original = "s3://us-bucket/spice";
        assert_eq!(
            read_replica_refresh_message("orders", original),
            "Failed to refresh dataset 'orders' (cayenne): this instance is a read replica of 's3://us-bucket/spice' and does not refresh datasets. Refresh it on the deployment that writes that location."
        );
        assert_eq!(
            read_replica_write_message("orders", original),
            "Failed to write to dataset 'orders' (cayenne): this instance is a read replica of 's3://us-bucket/spice' and does not write to datasets. Write to it on the deployment that writes that location."
        );
    }

    #[test]
    fn write_refused_off_writer_message_names_the_writer() {
        assert_eq!(
            write_refused_off_writer_message("aa1", Some("spice-b")),
            "Failed to write dataset 'aa1' (cayenne): instance 'spice-b' writes it, so this instance accepts no change to it and nothing was changed. Send the write to instance 'spice-b'; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            write_refused_off_writer_message("aa1", None),
            "Failed to write dataset 'aa1' (cayenne): another Spice instance writes it, so this instance accepts no change to it and nothing was changed. Send the write to the instance that writes it; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn write_stopped_off_writer_message_does_not_claim_nothing_changed() {
        assert_eq!(
            write_stopped_off_writer_message("aa1", Some("spice-b")),
            "Failed to write dataset 'aa1' (cayenne): instance 'spice-b' writes it now, so this instance stopped the write. A write that commits in parts, such as a long streaming insert, keeps the parts it committed before it stopped. Check the dataset on instance 'spice-b' before you send the write there; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
        assert_eq!(
            write_stopped_off_writer_message("aa1", None),
            "Failed to write dataset 'aa1' (cayenne): another Spice instance writes it now, so this instance stopped the write. A write that commits in parts, such as a long streaming insert, keeps the parts it committed before it stopped. Check the dataset on the instance that writes it before you send the write there; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    #[test]
    fn write_stopped_unconfirmed_writer_message_does_not_ask_for_a_retry() {
        assert_eq!(
            write_stopped_unconfirmed_writer_message("aa1"),
            "Failed to write dataset 'aa1' (cayenne): this instance stopped the write because it can no longer confirm that it writes the dataset: it is handing the dataset to another Spice instance, or it could not reach the dataset's state location in time. A write that commits in parts, such as a long streaming insert, keeps the parts it committed before it stopped. Check the dataset before you send the write again; `/v1/datasets?status=true` shows each dataset's writer. See: https://spiceai.org/docs/components/data-accelerators/cayenne"
        );
    }

    /// How long a shutdown-aware wait gets before the test calls it hung. Only an
    /// upper bound on a wake-up that should be immediate — before the fix these
    /// waits never returned at all, so any finite bound fails on the old code.
    const SHUTDOWN_WAIT_BOUND: Duration = Duration::from_secs(5);

    /// How long a parked waiter gets to observe the status update that wakes it.
    /// Only an upper bound on a wake-up that should be immediate: it turns a
    /// missed notification into a failure instead of a hung test.
    const WAKE_BOUND: Duration = Duration::from_secs(5);

    #[test]
    fn test_get_component_status() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        // Initially no status
        assert!(
            status
                .get_component_status("dataset:test_dataset")
                .is_none()
        );

        // Set status
        status.update_dataset(&dataset, ComponentStatus::Initializing);
        assert_eq!(
            status.get_component_status("dataset:test_dataset"),
            Some(ComponentStatus::Initializing)
        );

        // Update status
        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(
            status.get_component_status("dataset:test_dataset"),
            Some(ComponentStatus::Ready)
        );
    }

    #[test]
    fn management_error_does_not_block_readiness() {
        let status = RuntimeStatus::new();
        status.update_dataset(&TableReference::bare("orders"), ComponentStatus::Ready);
        assert!(status.is_ready());

        status.update_management(
            ComponentStatus::error_with_message(
                "Missing required secret: api_key. Specify a value.",
            ),
            "N/A",
        );

        assert!(
            status.is_ready(),
            "a failed Spice Cloud management connection must not flip /v1/ready"
        );
        let management = status
            .management_connection()
            .expect("management status is recorded");
        assert!(management.status.is_error());
        assert_eq!(management.endpoint, "N/A");
        assert_eq!(
            management.status.error_message(),
            Some("Missing required secret: api_key. Specify a value.")
        );
    }

    #[test]
    fn test_is_ready_false_while_dataset_ready_hold_is_active_on_registration() {
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnRegistration);
        status.update_dataset(
            &TableReference::bare("orders"),
            ComponentStatus::Initializing,
        );
        assert!(status.is_ready());

        status.hold_dataset_ready();
        assert!(
            !status.is_ready(),
            "an active ready-hold must keep /v1/ready false under OnRegistration"
        );

        status.release_dataset_ready();
        assert!(status.is_ready());
    }

    #[test]
    fn test_is_ready_false_until_the_components_are_registered() {
        for ready_state in [RuntimeReadyState::OnLoad, RuntimeReadyState::OnRegistration] {
            let status = RuntimeStatus::new();
            status.set_ready_state(ready_state);
            status.hold_ready_for_components();
            status.update_dataset(
                &TableReference::partial("runtime", "metrics"),
                ComponentStatus::Ready,
            );
            assert!(!status.is_ready());
            assert!(!status.is_ready_allowing_unhealthy());

            status.release_ready_for_components();
            assert!(status.is_ready());
            assert!(status.is_ready_allowing_unhealthy());
        }
    }

    #[test]
    fn test_is_ready_on_registration_requires_registered_component() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        status.set_ready_state(RuntimeReadyState::OnRegistration);

        // Empty statuses are not ready.
        assert!(!status.is_ready());

        // Initializing still counts as registered.
        status.update_dataset(&dataset, ComponentStatus::Initializing);
        assert!(status.is_ready());

        // Refreshing stays ready.
        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        assert!(status.is_ready());

        // Error still counts as registered for on_registration mode.
        status.update_dataset(&dataset, ComponentStatus::error());
        assert!(status.is_ready());

        // Explicit shutting down state for a component is not ready.
        status.update_dataset(&dataset, ComponentStatus::ShuttingDown);
        assert!(!status.is_ready());

        // Runtime-level shutdown always forces not ready.
        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert!(status.is_ready());
        status.mark_shutdown();
        assert!(!status.is_ready());
    }

    #[test]
    fn test_is_ready_on_registration_allows_mixed_component_states() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        status.set_ready_state(RuntimeReadyState::OnRegistration);

        status.update_dataset(&dataset, ComponentStatus::error());
        status.update_model("test_model", ComponentStatus::Initializing);
        status.update_tool("test_tool", ComponentStatus::Disabled);

        assert!(status.is_ready());

        status.update_tool("test_tool", ComponentStatus::ShuttingDown);
        assert!(!status.is_ready());
    }

    #[test]
    fn test_is_ready_on_registration_all_component_types() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("dataset_a");
        let view = TableReference::bare("view_a");

        status.set_ready_state(RuntimeReadyState::OnRegistration);

        status.update_catalog("catalog_a", ComponentStatus::Initializing);
        status.update_dataset(&dataset, ComponentStatus::error());
        status.update_model("model_a", ComponentStatus::Disabled);
        status.update_tool("tool_a", ComponentStatus::Refreshing);
        status.update_tool_catalog("tool_catalog_a", ComponentStatus::Ready);
        status.update_llm("llm_a", ComponentStatus::error());
        status.update_embedding("embedding_a", ComponentStatus::Initializing);
        status.update_view(&view, ComponentStatus::Ready);
        status.update_worker("worker_a", ComponentStatus::Disabled);
        status.update_cluster("cluster_node_a", ComponentStatus::error());

        assert!(
            status.is_ready(),
            "on_registration should be ready when all components are registered and none are ShuttingDown"
        );

        status.update_embedding("embedding_a", ComponentStatus::ShuttingDown);
        assert!(
            !status.is_ready(),
            "any component in ShuttingDown should make runtime not ready"
        );
    }

    #[test]
    fn test_is_ready_on_load_still_requires_ever_ready() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        status.set_ready_state(RuntimeReadyState::OnLoad);

        status.update_dataset(&dataset, ComponentStatus::Initializing);
        assert!(!status.is_ready());

        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert!(status.is_ready());

        // Once ever-ready is achieved, transient non-ready states still satisfy OnLoad mode.
        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        assert!(status.is_ready());
    }

    #[test]
    fn test_is_ready_on_load_ignores_a_removed_component_that_never_loaded() {
        let status = RuntimeStatus::new();
        let good = TableReference::bare("good");
        let bad = TableReference::bare("bad");

        status.set_ready_state(RuntimeReadyState::OnLoad);

        status.update_dataset(&good, ComponentStatus::Ready);
        status.update_dataset(&bad, ComponentStatus::error_with_message("file not found"));
        assert!(!status.is_ready());

        // Removing `bad` from the Spicepod disables it.
        status.update_dataset(&bad, ComponentStatus::Disabled);
        assert!(status.is_ready());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_skips_a_failed_component_on_load() {
        let status = RuntimeStatus::new();
        let good = TableReference::bare("good");
        let slow = TableReference::bare("slow");
        let bad = TableReference::bare("bad");

        status.set_ready_state(RuntimeReadyState::OnLoad);

        status.update_dataset(&good, ComponentStatus::Ready);
        status.update_dataset(&slow, ComponentStatus::Initializing);
        status.update_dataset(
            &bad,
            ComponentStatus::error_with_message("secret not found"),
        );
        // A dataset still on its first load blocks both checks.
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());

        status.update_dataset(&slow, ComponentStatus::Ready);
        // Settled with one failed dataset: full readiness stays false, the
        // unhealthy-tolerant check passes.
        assert!(!status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());

        // A retry after that failure stays unhealthy for allow_unhealthy; it does
        // not flip the probe back to not-ready. Visible status is still the retry.
        status.update_dataset(&bad, ComponentStatus::Initializing);
        assert_eq!(
            status.get_dataset_status(&bad),
            Some(ComponentStatus::Initializing)
        );
        assert!(!status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());

        // Recovery makes both checks pass.
        status.update_dataset(&bad, ComponentStatus::Ready);
        assert!(status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_holds_through_error_refreshing_retry_cycle() {
        let status = RuntimeStatus::new();
        let good = TableReference::bare("good");
        let bad = TableReference::bare("bad");
        status.set_ready_state(RuntimeReadyState::OnLoad);

        status.update_dataset(&good, ComponentStatus::Ready);
        status.update_dataset(&bad, ComponentStatus::Initializing);
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());

        status.update_dataset(
            &bad,
            ComponentStatus::error_with_message("bucket not found"),
        );
        assert!(!status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());
        assert_eq!(
            status.get_dataset_status(&bad),
            Some(ComponentStatus::error_with_message("bucket not found"))
        );

        for _ in 0..3 {
            status.update_dataset(&bad, ComponentStatus::Refreshing);
            assert_eq!(
                status.get_dataset_status(&bad),
                Some(ComponentStatus::Refreshing)
            );
            assert!(!status.is_ready());
            assert!(status.is_ready_allowing_unhealthy());

            status.update_dataset(
                &bad,
                ComponentStatus::error_with_message("bucket not found"),
            );
            assert_eq!(
                status.get_dataset_status(&bad),
                Some(ComponentStatus::error_with_message("bucket not found"))
            );
            assert!(!status.is_ready());
            assert!(status.is_ready_allowing_unhealthy());
        }
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_blocks_refreshing_before_any_failure() {
        let status = RuntimeStatus::new();
        let good = TableReference::bare("good");
        let slow = TableReference::bare("slow");
        status.set_ready_state(RuntimeReadyState::OnLoad);

        status.update_dataset(&good, ComponentStatus::Ready);
        status.update_dataset(&slow, ComponentStatus::Refreshing);
        assert_eq!(
            status.get_dataset_status(&slow),
            Some(ComponentStatus::Refreshing)
        );
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_clears_sticky_failure_on_first_ready() {
        let status = RuntimeStatus::new();
        let good = TableReference::bare("good");
        let bad = TableReference::bare("bad");
        status.set_ready_state(RuntimeReadyState::OnLoad);

        status.update_dataset(&good, ComponentStatus::Ready);
        status.update_dataset(
            &bad,
            ComponentStatus::error_with_message("bucket not found"),
        );
        status.update_dataset(&bad, ComponentStatus::Refreshing);
        assert!(!status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());

        status.update_dataset(&bad, ComponentStatus::Ready);
        assert!(status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());

        // After the first Ready, a later refresh is the ordinary ever-ready path:
        // both probes stay ready. Disabling the healthy dataset would make a
        // stale sticky flag look like "every dataset failed" during that refresh.
        status.update_dataset(&good, ComponentStatus::Disabled);
        status.update_dataset(&bad, ComponentStatus::Refreshing);
        assert_eq!(
            status.get_dataset_status(&bad),
            Some(ComponentStatus::Refreshing)
        );
        assert!(status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());
    }

    #[test]
    fn scheduled_work_is_not_held_back_by_a_component_that_failed() {
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnLoad);
        let loaded = TableReference::bare("loaded");
        let never_loaded = TableReference::bare("never_loaded");

        status.update_dataset(&loaded, ComponentStatus::Initializing);
        assert!(!status.is_ready_for_scheduled_work());

        status.update_dataset(&loaded, ComponentStatus::Ready);
        status.update_dataset(
            &never_loaded,
            ComponentStatus::error_with_message("source unreachable"),
        );
        assert!(status.is_ready_for_scheduled_work());

        // Every dataset in `Error`, each after it loaded: the data is still served.
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnLoad);
        status.update_dataset(&loaded, ComponentStatus::Ready);
        status.update_dataset(
            &loaded,
            ComponentStatus::error_with_message("source unreachable"),
        );
        assert!(status.is_ready_for_scheduled_work());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_requires_a_registered_component_and_respects_shutdown() {
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnLoad);
        assert!(!status.is_ready_allowing_unhealthy());

        let good = TableReference::bare("good");
        let bad = TableReference::bare("bad");
        status.update_dataset(&good, ComponentStatus::Ready);
        status.update_dataset(
            &bad,
            ComponentStatus::error_with_message("secret not found"),
        );
        assert!(status.is_ready_allowing_unhealthy());

        status.mark_shutdown();
        assert!(!status.is_ready_allowing_unhealthy());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_stays_not_ready_when_every_dataset_failed() {
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnLoad);
        let a = TableReference::bare("a");
        let b = TableReference::bare("b");

        status.update_dataset(&a, ComponentStatus::error_with_message("secret not found"));
        status.update_dataset(&b, ComponentStatus::error_with_message("bucket not found"));
        // A ready non-dataset component does not make up for every dataset failing.
        status.update_component_status("model:m", ComponentStatus::Ready);
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());

        // One dataset recovers: the runtime has something to serve.
        status.update_dataset(&a, ComponentStatus::Ready);
        assert!(status.is_ready_allowing_unhealthy());

        // A disabled dataset is not counted: the only remaining dataset failed.
        status.update_dataset(&a, ComponentStatus::Disabled);
        assert!(!status.is_ready_allowing_unhealthy());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_stays_not_ready_when_every_dataset_is_retrying_after_failure()
     {
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnLoad);
        let a = TableReference::bare("a");
        let b = TableReference::bare("b");

        status.update_dataset(&a, ComponentStatus::error_with_message("secret not found"));
        status.update_dataset(&b, ComponentStatus::error_with_message("bucket not found"));
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());

        status.update_dataset(&b, ComponentStatus::Refreshing);
        assert_eq!(
            status.get_dataset_status(&b),
            Some(ComponentStatus::Refreshing)
        );
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());

        status.update_dataset(&a, ComponentStatus::Refreshing);
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());
    }

    #[test]
    fn test_is_ready_allowing_unhealthy_without_datasets_tolerates_a_failed_component() {
        let status = RuntimeStatus::new();
        status.set_ready_state(RuntimeReadyState::OnLoad);
        status.update_component_status("model:ok", ComponentStatus::Ready);
        status.update_component_status("model:bad", ComponentStatus::error_with_message("x"));
        assert!(!status.is_ready());
        assert!(status.is_ready_allowing_unhealthy());
    }

    #[tokio::test]
    async fn test_wait_for_dataset_ready_already_ready() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        // Set dataset to ready before waiting
        status.update_dataset(&dataset, ComponentStatus::Ready);

        // Should return immediately
        assert_eq!(
            status.wait_for_dataset_ready(&dataset).await,
            WaitOutcome::Reached
        );
    }

    /// Spawns `wait_for_dataset_ready` and lets it run until it parks.
    ///
    /// The `#[tokio::test]` runtime is current-thread, so `yield_now` polls the
    /// spawned waiter once before this returns: it subscribes, checks the status,
    /// and either parks on the change notification or has already finished.
    async fn spawn_parked_waiter(
        status: &Arc<RuntimeStatus>,
        dataset: &TableReference,
    ) -> tokio::task::JoinHandle<WaitOutcome> {
        let status = Arc::clone(status);
        let dataset = dataset.clone();
        let waiter = tokio::spawn(async move { status.wait_for_dataset_ready(&dataset).await });
        tokio::task::yield_now().await;
        waiter
    }

    /// The outcome of a waiter that the last status update should have woken.
    async fn woken_outcome(waiter: tokio::task::JoinHandle<WaitOutcome>) -> WaitOutcome {
        tokio::time::timeout(WAKE_BOUND, waiter)
            .await
            .expect("the status update should wake the waiter")
            .expect("waiter task should not panic")
    }

    #[tokio::test]
    async fn test_wait_for_dataset_ready_becomes_ready() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        // Set dataset to initializing
        status.update_dataset(&dataset, ComponentStatus::Initializing);

        let waiter = spawn_parked_waiter(&status, &dataset).await;
        assert!(
            !waiter.is_finished(),
            "the wait must block while the dataset is Initializing"
        );

        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(woken_outcome(waiter).await, WaitOutcome::Reached);
    }

    #[tokio::test]
    async fn test_wait_for_dataset_ready_not_yet_registered() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        // Dataset not registered: the waiter subscribes to it as Initializing and
        // parks until the dataset is registered as Ready.
        let waiter = spawn_parked_waiter(&status, &dataset).await;
        assert!(
            !waiter.is_finished(),
            "the wait must block while the dataset is not registered"
        );

        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(woken_outcome(waiter).await, WaitOutcome::Reached);
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        status.update_dataset(&dataset, ComponentStatus::Initializing);

        // Both waiters are parked subscribers before the update, so it is the
        // update that wakes them, not an already-Ready status.
        let handle1 = spawn_parked_waiter(&status, &dataset).await;
        let handle2 = spawn_parked_waiter(&status, &dataset).await;
        assert!(
            !handle1.is_finished() && !handle2.is_finished(),
            "both waiters must be parked while the dataset is Initializing"
        );

        // Set ready - both should wake up
        status.update_dataset(&dataset, ComponentStatus::Ready);

        assert_eq!(woken_outcome(handle1).await, WaitOutcome::Reached);
        assert_eq!(woken_outcome(handle2).await, WaitOutcome::Reached);
    }

    /// The wait has no deadline of its own: an hour on the (paused) clock with no
    /// status change leaves it parked, and only the update releases it.
    #[tokio::test(start_paused = true)]
    async fn test_wait_for_dataset_ready_waits_indefinitely() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        // Set dataset to initializing
        status.update_dataset(&dataset, ComponentStatus::Initializing);

        let waiter = spawn_parked_waiter(&status, &dataset).await;
        tokio::time::advance(Duration::from_hours(1)).await;
        assert!(
            !waiter.is_finished(),
            "the wait must not give up while the runtime is running"
        );

        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(woken_outcome(waiter).await, WaitOutcome::Reached);
    }

    /// A component wait must return once shutdown starts, even though the
    /// component never reaches `Ready`: `mark_shutdown` cancels the shutdown
    /// token but leaves the per-component watch channel open, so a wait that only
    /// awaited `changed()` parked forever.
    #[tokio::test]
    async fn test_wait_for_dataset_ready_returns_on_shutdown() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("never_ready");

        status.update_dataset(&dataset, ComponentStatus::Initializing);

        let waiter = {
            let status = Arc::clone(&status);
            let dataset = dataset.clone();
            tokio::spawn(async move { status.wait_for_dataset_ready(&dataset).await })
        };

        status.mark_shutdown();

        let outcome = tokio::time::timeout(SHUTDOWN_WAIT_BOUND, waiter)
            .await
            .expect("wait_for_dataset_ready should return once shutdown starts")
            .expect("waiter task should not panic");
        assert_eq!(outcome, WaitOutcome::ShuttingDown);
        // The component is still Initializing, so the caller must be told the
        // status was never reached rather than being allowed to proceed.
        assert_eq!(
            status.get_component_status("dataset:never_ready"),
            Some(ComponentStatus::Initializing)
        );
    }

    /// Same for the registered-only wait, whose loop had the same shape.
    #[tokio::test]
    async fn test_wait_for_dataset_registered_returns_on_shutdown() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("never_registered");

        status.update_dataset(&dataset, ComponentStatus::Initializing);

        let waiter = {
            let status = Arc::clone(&status);
            let dataset = dataset.clone();
            tokio::spawn(async move { status.wait_for_dataset_registered(&dataset).await })
        };

        status.mark_shutdown();

        let outcome = tokio::time::timeout(SHUTDOWN_WAIT_BOUND, waiter)
            .await
            .expect("wait_for_dataset_registered should return once shutdown starts")
            .expect("waiter task should not panic");
        assert_eq!(outcome, WaitOutcome::ShuttingDown);
    }

    /// A wait entered *after* shutdown has already started must return without
    /// awaiting a status change that can never come.
    #[tokio::test]
    async fn test_wait_for_dataset_ready_returns_when_already_shut_down() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("never_ready");

        status.update_dataset(&dataset, ComponentStatus::Initializing);
        status.mark_shutdown();

        let outcome =
            tokio::time::timeout(SHUTDOWN_WAIT_BOUND, status.wait_for_dataset_ready(&dataset))
                .await
                .expect("wait_for_dataset_ready should return immediately when already shut down");
        assert_eq!(outcome, WaitOutcome::ShuttingDown);
    }

    /// A component that is already `Ready` when shutdown has started still
    /// reports `Reached` — shutdown only reports the status it prevented.
    #[tokio::test]
    async fn test_wait_for_dataset_ready_after_shutdown_still_reports_ready_component() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("ready_dataset");

        status.update_dataset(&dataset, ComponentStatus::Ready);
        status.mark_shutdown();

        assert_eq!(
            status.wait_for_dataset_ready(&dataset).await,
            WaitOutcome::Reached
        );
    }

    /// `wait_for_ready` polls `is_ready()`, which returns `false` for the rest of
    /// the process once shutdown starts — so without racing the shutdown token it
    /// busy-polled forever.
    #[tokio::test]
    async fn test_wait_for_ready_returns_on_shutdown() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("never_ready");

        status.update_dataset(&dataset, ComponentStatus::Initializing);
        assert!(!status.is_ready());

        let waiter = {
            let status = Arc::clone(&status);
            tokio::spawn(async move { status.wait_for_ready().await })
        };

        status.mark_shutdown();

        let outcome = tokio::time::timeout(SHUTDOWN_WAIT_BOUND, waiter)
            .await
            .expect("wait_for_ready should return once shutdown starts")
            .expect("waiter task should not panic");
        assert_eq!(outcome, WaitOutcome::ShuttingDown);
    }

    /// Shutdown must not be the only way out: a wait still blocks while the
    /// runtime is running and not yet ready.
    #[tokio::test]
    async fn test_wait_for_ready_still_blocks_while_not_ready() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("slow_dataset");

        status.update_dataset(&dataset, ComponentStatus::Initializing);

        assert!(
            tokio::time::timeout(Duration::from_millis(250), status.wait_for_ready())
                .await
                .is_err(),
            "wait_for_ready should still block while the runtime is running and not ready"
        );

        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(status.wait_for_ready().await, WaitOutcome::Reached);
    }

    #[tokio::test]
    async fn test_notifier_updates_on_status_change() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("test_dataset");

        // Get a receiver before any status is set
        let mut receiver = status.get_or_create_notifier("dataset:test_dataset");
        assert_eq!(*receiver.borrow(), ComponentStatus::Initializing);

        // Update status
        status.update_dataset(&dataset, ComponentStatus::Refreshing);

        // Wait for change
        receiver.changed().await.expect("should receive change");
        assert_eq!(*receiver.borrow(), ComponentStatus::Refreshing);

        // Update to ready
        status.update_dataset(&dataset, ComponentStatus::Ready);
        receiver.changed().await.expect("should receive change");
        assert_eq!(*receiver.borrow(), ComponentStatus::Ready);
    }

    #[test]
    fn recovery_keeps_pending_writes_out_of_cache_warmup() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let traces = TableReference::bare("traces");
        status.hold_dataset_ready();
        for table in [&logs, &traces] {
            status.update_dataset(table, ComponentStatus::Refreshing);
        }

        let first = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::Ready);
        let second = status.begin_dataset_recovery(&logs);
        let other = status.begin_dataset_recovery(&traces);
        status.update_dataset(&traces, ComponentStatus::Ready);
        status.update_dataset(&logs, ComponentStatus::Ready);
        first.finish();
        assert!(!status.dataset_ready_is_held_or_applied(&logs));
        other.finish();
        assert_eq!(status.dataset_ready_or_held_keys(), vec![traces.clone()]);
        assert_eq!(
            status.get_dataset_status(&traces),
            Some(ComponentStatus::Refreshing)
        );

        status.release_dataset_ready();
        assert_eq!(
            status.get_dataset_status(&traces),
            Some(ComponentStatus::Ready)
        );
        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Refreshing)
        );
        assert!(!status.is_ready());
        second.finish();
        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
    }

    #[test]
    fn takeover_cannot_inherit_the_previous_tables_readiness() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        for table in ["metrics", "task_history"] {
            status.update_dataset(
                &TableReference::partial("runtime", table),
                ComponentStatus::Ready,
            );
        }
        status.update_view(&TableReference::bare("report"), ComponentStatus::Ready);
        status.update_dataset(&logs, ComponentStatus::Ready);
        assert!(status.is_ready());
        let old = status.begin_dataset_recovery(&logs);
        let current = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::Ready);
        old.finish();
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());
        status.set_ready_state(RuntimeReadyState::OnRegistration);
        assert!(!status.is_ready());
        assert!(!status.is_ready_allowing_unhealthy());
        let peer = TableReference::bare("healthy");
        for state in [ComponentStatus::Initializing, ComponentStatus::Refreshing] {
            status.update_dataset(&peer, state);
            assert!(!status.is_ready_allowing_unhealthy());
        }
        status.update_dataset(&peer, ComponentStatus::Ready);
        assert!(status.is_ready_allowing_unhealthy());
        assert!(!status.is_ready());
        drop(current);
        assert!(!status.is_ready());
        let retry = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::Ready);
        retry.finish();
        assert!(status.is_ready());
    }

    #[test]
    fn incomplete_registration_does_not_publish_a_refresh() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        status.update_dataset(&logs, ComponentStatus::Refreshing);
        let cancelled = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::Ready);
        drop(cancelled);
        assert!(status.dataset_recovery_pending(&logs));
        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Refreshing)
        );
        assert!(!status.is_ready());
        // The failed installation can still finish a refresh before its
        // replacement starts recovery.
        status.update_dataset(&logs, ComponentStatus::Ready);
        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Refreshing)
        );
        assert!(!status.is_ready());
        let retried = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::Ready);
        status.update_dataset(&logs, ComponentStatus::Refreshing);
        retried.finish();
        assert!(!status.dataset_recovery_pending(&logs));
        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Refreshing)
        );
        assert!(!status.is_ready());
        status.update_dataset(&logs, ComponentStatus::Ready);
        assert!(status.is_ready());
    }

    #[test]
    fn a_replacement_without_a_log_discards_the_failed_tables_refresh() {
        let status = RuntimeStatus::new();
        let table = TableReference::bare("logs");
        status.update_dataset(&table, ComponentStatus::Refreshing);
        drop(status.begin_dataset_recovery(&table));
        status.update_dataset(&table, ComponentStatus::Ready);
        status.clear_dataset_recovery(&table);
        assert_eq!(
            status.get_dataset_status(&table),
            Some(ComponentStatus::Refreshing)
        );
        status.update_dataset(&table, ComponentStatus::Ready);
        assert_eq!(
            status.get_dataset_status(&table),
            Some(ComponentStatus::Ready)
        );
    }

    #[test]
    fn recovery_delays_a_refresh_already_waiting_for_warmup() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        status.update_dataset(&logs, ComponentStatus::Refreshing);
        status.hold_dataset_ready();
        status.update_dataset(&logs, ComponentStatus::Ready);
        let replay = status.begin_dataset_recovery(&logs);
        assert!(!status.dataset_ready_is_held_or_applied(&logs));
        replay.finish();
        assert!(status.dataset_ready_is_held_or_applied(&logs));
        status.release_dataset_ready();
        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
    }

    #[test]
    fn replay_completion_does_not_hide_an_unrelated_refresh_failure() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        status.update_dataset(&logs, ComponentStatus::Refreshing);
        let replay = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::Ready);
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message("accelerator file unreadable"),
        );

        replay.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status
                .get_dataset_status(&logs)
                .and_then(|current| current.error_message().map(ToOwned::to_owned)),
            Some("accelerator file unreadable".to_string())
        );
        assert!(!status.is_ready());
    }

    #[test]
    fn replay_completion_releases_the_recovery_gate_error() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let replay = status.begin_dataset_recovery(&logs);
        let gate_error =
            "Failed to query dataset 'logs': its acknowledged ingest log has not been recovered";
        status.update_dataset(&logs, ComponentStatus::error_with_message(gate_error));

        replay.finish_ready(gate_error.to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
    }

    #[test]
    fn successful_replay_retry_clears_the_previous_recovery_error() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        status.update_dataset(&logs, ComponentStatus::Refreshing);
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Failed to replay ingest log: record 2 unreadable");
        drop(failed);
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message("Failed to replay ingest log: record 2 unreadable"),
        );

        let retry = status.begin_dataset_recovery(&logs);
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
    }

    #[test]
    fn successful_replay_retry_clears_a_wrapped_unreadable_log_error() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Unable to register table: record 2 unreadable");
        drop(failed);
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message(
                "Failed to find latest timestamp in accelerated table: External error: Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 2 of '/state/000000.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne. Is the 'time_column' parameter correct?",
            ),
        );

        let retry = status.begin_dataset_recovery(&logs);
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
    }

    #[test]
    fn successful_replay_preserves_a_wal_read_error_written_during_retry() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let retry = status.begin_dataset_recovery(&logs);
        let error = "Failed to find latest timestamp in accelerated table: External error: Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 2 of '/state/000000.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne. Is the 'time_column' parameter correct?";
        status.update_dataset(&logs, ComponentStatus::error_with_message(error));

        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(error))
        );
    }

    #[test]
    fn successful_replay_preserves_a_reissued_prior_wal_read_error() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Unable to register table: record 2 unreadable");
        drop(failed);
        let error = "Failed to find latest timestamp in accelerated table: External error: Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 2 of '/state/000000.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne. Is the 'time_column' parameter correct?";
        status.update_dataset(&logs, ComponentStatus::error_with_message(error));

        let retry = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::error_with_message(error));
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(error))
        );
    }

    #[test]
    fn successful_replay_clears_an_explicitly_cleared_read_error_reissued_during_retry() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let read_error = "Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 2 of '/state/000000.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        let refresh_error = format!(
            "Failed to find latest timestamp in accelerated table: External error: {read_error}. Is the 'time_column' parameter correct?"
        );
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Unable to register table: record 2 unreadable");
        drop(failed);
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message(refresh_error.clone()),
        );

        let retry = status.begin_dataset_recovery(&logs);
        status.update_dataset(&logs, ComponentStatus::error_with_message(refresh_error));
        retry.finish_ready_clearing(
            "acknowledged ingest log has not been recovered".to_string(),
            vec![read_error.to_string()],
        );

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
    }

    #[test]
    fn successful_replay_preserves_errors_other_than_the_explicitly_cleared_read_error() {
        let read_error = "Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 2 of '/state/000000.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne";
        let different_read_error = read_error.replace("record 2", "record 3");
        for error in [
            different_read_error.clone(),
            format!(
                "Failed to find latest timestamp in accelerated table: External error: {different_read_error}. Is the 'time_column' parameter correct?"
            ),
            format!("accelerator file unreadable; earlier error: {read_error}"),
            format!(
                "Failed to find latest timestamp in accelerated table: External error: accelerator file unreadable; earlier error: {read_error}. Is the 'time_column' parameter correct?"
            ),
        ] {
            let status = RuntimeStatus::new();
            let logs = TableReference::bare("logs");
            let retry = status.begin_dataset_recovery(&logs);
            status.update_dataset(&logs, ComponentStatus::error_with_message(error.clone()));
            retry.finish_ready_clearing(
                "acknowledged ingest log has not been recovered".to_string(),
                vec![read_error.to_string()],
            );

            assert_eq!(
                status.get_dataset_status(&logs),
                Some(ComponentStatus::error_with_message(error))
            );
            assert!(!status.is_ready());
        }
    }

    #[test]
    fn replay_completion_preserves_a_later_error_quoting_the_old_failure() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failure = "Unable to register table: record 2 unreadable";
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay(failure);
        drop(failed);
        status.update_dataset(&logs, ComponentStatus::error_with_message(failure));

        let retry = status.begin_dataset_recovery(&logs);
        let later_error = format!("accelerator file unreadable; earlier error: {failure}");
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message(later_error.clone()),
        );
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(later_error))
        );
    }

    #[test]
    fn replay_retry_preserves_an_unrelated_error_mentioning_the_ingest_log() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Failed to replay ingest log: record 2 unreadable");
        drop(failed);
        let unrelated = "accelerator file unreadable; acknowledged ingest log still pending";
        status.update_dataset(&logs, ComponentStatus::error_with_message(unrelated));

        let retry = status.begin_dataset_recovery(&logs);
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(unrelated))
        );
    }

    #[test]
    fn replay_retry_preserves_a_nonrecord_error_with_an_unreadable_quote() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Unable to register table: record 2 unreadable");
        drop(failed);
        let unrelated = "Failed to query dataset 'logs' (cayenne): acknowledged ingest log record quota exceeded; earlier probe said the file is unreadable, so a complete result cannot be returned.";
        status.update_dataset(&logs, ComponentStatus::error_with_message(unrelated));

        let retry = status.begin_dataset_recovery(&logs);
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(unrelated))
        );
    }

    #[test]
    fn replay_retry_preserves_an_unrelated_error_quoting_a_complete_ingest_log_error() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Unable to register table: record 2 unreadable");
        drop(failed);
        let prior_error = "Failed to find latest timestamp in accelerated table: External error: Failed to query dataset 'logs' (cayenne): acknowledged ingest log record 2 of '/state/000000.seg' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne. Is the 'time_column' parameter correct?";
        status.update_dataset(&logs, ComponentStatus::error_with_message(prior_error));

        let retry = status.begin_dataset_recovery(&logs);
        let unrelated = format!("accelerator file unreadable; prior failure: {prior_error}");
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message(unrelated.clone()),
        );
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(unrelated))
        );
    }

    #[test]
    fn replay_completion_preserves_an_unrelated_error_quoting_the_gate() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let gate =
            "Failed to query dataset 'logs': its acknowledged ingest log has not been recovered";
        let replay = status.begin_dataset_recovery(&logs);
        let unrelated = format!("accelerator file unreadable; prior failure: {gate}");
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message(unrelated.clone()),
        );
        replay.finish_ready(gate.to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(unrelated))
        );
    }

    #[test]
    fn replay_completion_preserves_an_error_with_a_gate_prefix() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let gate =
            "Failed to query dataset 'logs': its acknowledged ingest log has not been recovered";
        let replay = status.begin_dataset_recovery(&logs);
        let error = format!(
            "Failed to find latest timestamp in accelerated table: External error: {gate}; accelerator file unreadable"
        );
        status.update_dataset(&logs, ComponentStatus::error_with_message(error.clone()));
        replay.finish_ready(gate.to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::error_with_message(error))
        );
    }

    #[test]
    fn successful_local_replay_finishes_initializing_or_refreshing() {
        for initial in [ComponentStatus::Initializing, ComponentStatus::Refreshing] {
            let status = RuntimeStatus::new();
            let logs = TableReference::bare("logs");
            status.update_dataset(&logs, initial);

            let replay = status.begin_dataset_recovery(&logs);
            replay.finish_ready("acknowledged ingest log has not been recovered".to_string());

            assert_eq!(
                status.get_dataset_status(&logs),
                Some(ComponentStatus::Ready)
            );
        }
    }

    #[test]
    fn replay_retry_preserves_an_unrelated_error_before_it_starts() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Failed to replay ingest log: record 2 unreadable");
        drop(failed);
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message("Failed to replay ingest log: record 2 unreadable"),
        );
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message("accelerator file unreadable"),
        );

        let retry = status.begin_dataset_recovery(&logs);
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status
                .get_dataset_status(&logs)
                .and_then(|current| current.error_message().map(ToOwned::to_owned)),
            Some("accelerator file unreadable".to_string())
        );
        assert!(!status.is_ready());
    }

    #[test]
    fn interrupted_retry_keeps_the_recorded_replay_failure() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        let failed = status.begin_dataset_recovery(&logs);
        failed.record_failed_replay("Failed to replay ingest log: record 2 unreadable");
        drop(failed);
        status.update_dataset(
            &logs,
            ComponentStatus::error_with_message("Failed to replay ingest log: record 2 unreadable"),
        );
        drop(status.begin_dataset_recovery(&logs));

        let retry = status.begin_dataset_recovery(&logs);
        retry.finish_ready("acknowledged ingest log has not been recovered".to_string());

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
    }

    #[test]
    fn replacement_keeps_ready_deferred_by_the_previous_registration() {
        let status = RuntimeStatus::new();
        let logs = TableReference::bare("logs");
        status.update_dataset(&logs, ComponentStatus::Refreshing);
        drop(status.begin_dataset_recovery(&logs));
        status.update_dataset(&logs, ComponentStatus::Ready);

        let replacement = status.begin_dataset_recovery(&logs);
        replacement.finish();

        assert_eq!(
            status.get_dataset_status(&logs),
            Some(ComponentStatus::Ready)
        );
    }

    #[test]
    fn test_deferred_dataset_ready_is_not_applied_until_release() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");

        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        status.hold_dataset_ready();
        status.update_dataset(&dataset, ComponentStatus::Ready);

        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(ComponentStatus::Refreshing),
            "Ready must not apply while dataset ready is held"
        );
        assert!(
            !status.is_ready(),
            "runtime ready must wait for the held dataset Ready"
        );
        assert!(
            status.dataset_ready_is_held_or_applied(&dataset),
            "held Ready must be visible to waiters that cannot look at get_dataset_status"
        );

        status.release_dataset_ready();

        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
        assert!(
            status.dataset_ready_is_held_or_applied(&dataset),
            "applied Ready must still be visible after release"
        );
    }

    #[test]
    fn test_deferred_dataset_ready_skips_a_dataset_that_errored() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");

        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        status.hold_dataset_ready();
        status.update_dataset(&dataset, ComponentStatus::Ready);
        status.update_dataset(
            &dataset,
            ComponentStatus::error_with_message("refresh failed"),
        );

        status.release_dataset_ready();

        assert!(
            status
                .get_dataset_status(&dataset)
                .is_some_and(|s| s.is_error()),
            "an error after a deferred Ready must not be overwritten with Ready"
        );
        assert!(!status.is_ready());
    }

    /// Forced interleaving: a concurrent Error that arrives after `take()` must
    /// not be overwritten by replaying a stale Ready from the pending set.
    #[test]
    fn test_release_does_not_overwrite_concurrent_error_after_take() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");

        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        status.hold_dataset_ready();
        status.update_dataset(&dataset, ComponentStatus::Ready);

        let barrier = Arc::new(Barrier::new(2));
        let status_err = Arc::clone(&status);
        let dataset_err = dataset.clone();
        let barrier_err = Arc::clone(&barrier);

        let err_thread = thread::spawn(move || {
            // Block until release has taken the hold write lock (or finished).
            // Parking briefly lets release enter the critical section first on
            // typical schedulers; the barrier then forces Error to contend.
            barrier_err.wait();
            status_err.update_dataset(
                &dataset_err,
                ComponentStatus::error_with_message("refresh failed"),
            );
        });

        // Enter release; Error thread starts contending once we pass the barrier.
        barrier.wait();
        status.release_dataset_ready();
        err_thread.join().expect("error thread");

        assert!(
            status
                .get_dataset_status(&dataset)
                .is_some_and(|s| s.is_error()),
            "concurrent Error after take must win over stale Ready replay"
        );
    }

    #[tokio::test]
    async fn test_wait_for_dataset_ready_waits_for_deferred_release() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");
        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        status.hold_dataset_ready();
        status.update_dataset(&dataset, ComponentStatus::Ready);

        // The waiter has been polled once against the held Ready before this check.
        let waiter = spawn_parked_waiter(&status, &dataset).await;
        assert!(
            !waiter.is_finished(),
            "wait_for_dataset_ready must not observe a held Ready"
        );

        status.release_dataset_ready();
        assert_eq!(woken_outcome(waiter).await, WaitOutcome::Reached);
    }

    #[test]
    fn test_dataset_ready_applies_immediately_after_release() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");

        status.hold_dataset_ready();
        status.release_dataset_ready();
        status.update_dataset(&dataset, ComponentStatus::Ready);

        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(ComponentStatus::Ready)
        );
        assert!(status.is_ready());
    }

    #[test]
    fn a_refreshing_dataset_that_was_never_ready_has_not_been_ready() {
        let status = RuntimeStatus::new();
        let first_load = TableReference::bare("first_load");
        let refreshed = TableReference::bare("refreshed");

        status.update_dataset(&first_load, ComponentStatus::Initializing);
        status.update_dataset(&first_load, ComponentStatus::Refreshing);
        status.update_dataset(&refreshed, ComponentStatus::Ready);
        status.update_dataset(&refreshed, ComponentStatus::Refreshing);

        assert!(
            !status.has_dataset_ever_been_ready(&first_load),
            "a dataset whose first load is in flight has never been ready"
        );
        assert!(
            status.has_dataset_ever_been_ready(&refreshed),
            "a dataset refreshing data it already loaded has been ready"
        );
        assert!(
            !status.has_dataset_ever_been_ready(&TableReference::bare("unregistered")),
            "an unregistered dataset has never been ready"
        );
    }

    #[test]
    fn unavailable_model_message_explains_each_absent_state() {
        assert_eq!(
            unavailable_model_message(
                "m",
                Some(ComponentStatus::error_with_message("Insufficient Balance"))
            )
            .as_deref(),
            Some(
                "Model 'm' failed to load, so it cannot serve requests. Cause: Insufficient Balance"
            )
        );
        assert_eq!(
            unavailable_model_message("m", Some(ComponentStatus::error())).as_deref(),
            Some(
                "Model 'm' failed to load, so it cannot serve requests. Check the Spice runtime logs for the cause."
            )
        );
        for loading in [
            ComponentStatus::Initializing,
            ComponentStatus::NotLoaded,
            ComponentStatus::Refreshing,
        ] {
            assert_eq!(
                unavailable_model_message("m", Some(loading.clone())).as_deref(),
                Some("Model 'm' is still loading. Retry once it is ready."),
                "{loading:?}"
            );
        }
        // No status, or one that does not explain the absence (a removed model is `Disabled`),
        // leaves the caller's own "not found" message in place.
        for unexplained in [
            None,
            Some(ComponentStatus::Ready),
            Some(ComponentStatus::Disabled),
            Some(ComponentStatus::ShuttingDown),
        ] {
            assert_eq!(
                unavailable_model_message("m", unexplained.clone()),
                None,
                "{unexplained:?}"
            );
        }
    }

    #[test]
    fn unavailable_reasons_read_the_matching_status_kind() {
        let status = RuntimeStatus::new();
        status.update_model("m", ComponentStatus::error_with_message("boom"));
        status.update_embedding("e", ComponentStatus::Initializing);

        assert!(status.unavailable_model_reason("m").is_some());
        assert_eq!(status.unavailable_embedding_reason("m"), None);
        assert!(status.unavailable_embedding_reason("e").is_some());
        assert_eq!(status.unavailable_model_reason("e"), None);
    }

    #[test]
    fn changes_decode_error_stays_error_until_cleared() {
        const SECRET: &str = "s3cr3t-token-value";
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");
        let message = "Failed to decode a change event for dataset 'orders' from Kafka topic 't' partition 0 offset 1, so that event was skipped and the dataset is Error until a full refresh or restart. Cause: missing_required_field. See: https://spiceai.org/docs/components/data-connectors/debezium";
        assert!(
            !message.contains(SECRET),
            "the sticky Error message must not include payload values"
        );

        status.update_dataset(&dataset, ComponentStatus::Ready);
        status.mark_changes_decode_degraded(&dataset, message.to_string());

        assert!(status.is_changes_decode_degraded(&dataset));
        let error = status.get_dataset_status(&dataset).expect("status");
        assert!(error.is_error());
        assert_eq!(error.error_message(), Some(message));

        status.update_dataset(&dataset, ComponentStatus::Ready);
        let still_error = status.get_dataset_status(&dataset).expect("status");
        assert!(
            still_error.is_error(),
            "Ready must not clear a sticky CDC decode error, got {still_error:?}"
        );
        assert_eq!(still_error.error_message(), Some(message));

        status.update_dataset(&dataset, ComponentStatus::Refreshing);
        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(ComponentStatus::Refreshing)
        );
        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(ComponentStatus::Refreshing),
            "Ready is ignored while the sticky decode error is set, so a refresh in progress stays Refreshing"
        );

        status.clear_changes_decode_degraded(&dataset);
        assert!(!status.is_changes_decode_degraded(&dataset));
        status.update_dataset(&dataset, ComponentStatus::Ready);
        assert_eq!(
            status.get_dataset_status(&dataset),
            Some(ComponentStatus::Ready)
        );
    }

    #[test]
    fn releasing_held_ready_does_not_clear_a_decode_error() {
        let status = RuntimeStatus::new();
        let dataset = TableReference::bare("orders");

        status.hold_dataset_ready();
        status.update_dataset(&dataset, ComponentStatus::Ready);
        status.mark_changes_decode_degraded(
            &dataset,
            "Failed to decode a change event for dataset 'orders' from Kafka topic 't' partition 0 offset 1, so that event was skipped and the dataset is Error until a full refresh or restart. Cause: json_parse. See: https://spiceai.org/docs/components/data-connectors/debezium".to_string(),
        );
        status.release_dataset_ready();

        let error = status.get_dataset_status(&dataset).expect("status");
        assert!(
            error.is_error(),
            "a held Ready applied on release must not hide a sticky decode error"
        );
    }

    /// A dataset's writer is unknown until its acceleration is built: only then
    /// is it recorded as shared (with the location's writer) or not shared, so a
    /// shared dataset still loading never reports this instance as its writer.
    #[test]
    fn dataset_writer_is_unknown_until_the_acceleration_is_built() {
        let status = RuntimeStatus::new();
        let shared = TableReference::bare("shared");
        let alone = TableReference::bare("alone");
        assert_eq!(status.dataset_writer(&shared), WriterKnown::Unknown);
        assert_eq!(status.dataset_writer(&alone), WriterKnown::Unknown);

        let (tx, rx) = tokio::sync::watch::channel(None);
        status.set_dataset_writer(&shared, rx);
        status.set_dataset_not_shared(&alone);
        assert_eq!(status.dataset_writer(&shared), WriterKnown::Shared(None));
        assert_eq!(status.dataset_writer(&alone), WriterKnown::NotShared);

        tx.send_replace(Some(Arc::from("writer-a")));
        assert_eq!(
            status.dataset_writer(&shared),
            WriterKnown::Shared(Some("writer-a".to_string()))
        );

        status.remove_dataset_freshness(&shared);
        assert_eq!(status.dataset_writer(&shared), WriterKnown::Unknown);
    }
}
