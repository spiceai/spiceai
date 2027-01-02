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

use crate::dataconnector::parameters::RuntimeConnectorContext;
use crate::datafusion::resolve_table_reference;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::accelerated::refresh_completion::{RefreshCompletionOutcome, RefreshCompletionWaiter};
use crate::accelerated::write::dual_write::cayenne_refuses_work_until_reload;
use crate::cluster::partition::combine_partition_exprs;
use crate::config::ClusterRole;
use crate::dataaccelerator::BootstrapStatus;
use crate::dataconnector::reconnecting::{
    ConnectorBuilder, ReconnectingConnector, SourceUnavailable,
};
use crate::dataconnector::refresh_source::ConnectorRefreshSource;
use crate::datafusion::{AcceleratorBootstrap, TableInstance, WRITER_ROLE_RELOAD_RETRY};
use crate::init::dataset_initialization::DatasetInitialization;
use crate::init::dataset_loads::DatasetLoad;
use crate::{
    AcceleratedTableInvalidChangesSnafu, AcceleratorEngineNotAvailableSnafu,
    DataConnectorNotInBuildSnafu, DrasiWithoutChangeStreamSnafu,
    DurableWriteBackCompositePrimaryKeySnafu, DurableWriteBackPrerequisitesUnmetSnafu,
    DurableWriteBackRecreatingModeSnafu, DurableWriteBackUndeclaredPrimaryKeySnafu,
    DurableWriteBackUnsupportedBySourceSnafu, DurableWriteBackWithRetentionSnafu, Error,
    FullTextSearchRequiresAccelerationSnafu, HotReloadRefreshFailedSnafu,
    HotReloadRefreshTimedOutSnafu, LogErrors, OdbcNotInstalledSnafu, PermanentDatasetFailureSnafu,
    Result, Runtime, SidecarColdTierSnafu, UnableToAttachDataConnectorSnafu,
    UnableToBuildDatasetSnafu, UnableToCreateAcceleratedTableSnafu,
    UnableToInitializeDataConnectorSnafu, UnableToLoadDatasetConnectorSnafu,
    UnknownDataConnectorSnafu,
    component::dataset::{
        Dataset,
        acceleration::{Acceleration, DurableWriteBackKey, Engine, Mode, RefreshMode},
        builder::DatasetBuilder,
    },
    component::{
        AcceleratedComponent, deprecated_ready_state_warning, disabled_acceleration_warning,
    },
    dataaccelerator::{AccelerationSource, validate_snapshot_paths},
    dataconnector::{
        self, ConnectorComponent, DataConnector, ODBC_DATACONNECTOR, SCYLLADB_DATACONNECTOR,
        SCYLLADB_FEATURE,
        deferred::DeferredConnector,
        localpod::{LOCALPOD_DATACONNECTOR, LocalPodConnector},
        parameters::ConnectorParamsBuilder,
    },
    embeddings::connector::EmbeddingConnector,
    federated::FederatedTable,
    search::full_text::connector::FullTextConnector,
    status,
    tracing_util::dataset_registered_trace,
};
use app::App;
use data_components::incremental_append::incremental_append_source;
use datafusion::common::{ResolvedTableReference, TableReference};
use futures::StreamExt;
use futures::future::join_all;
use opentelemetry::KeyValue;
use runtime_metrics::{self as metrics, components::register_component_metric};
use runtime_state_location::RUNTIME_STATE_DOCS;
use runtime_table::accelerated::checkpoint_primary_key::records_acceleration_primary_key;
use snafu::prelude::*;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use util::{RetryError, fibonacci_backoff::FibonacciBackoffBuilder, retry};
use util::{error_spaced, warn_spaced};

/// How long a hot reload waits for the accelerated table it just recreated to
/// complete its first refresh before abandoning the in-place swap and reloading
/// the dataset from scratch.
///
/// Sized to cover an ordinary reload of a non-file acceleration — file
/// accelerations do not take this path at all
/// (`accelerated_dataset_supports_hot_reload`) — while still recovering without a
/// process restart when the refresh never completes.
///
/// This bounds one dataset, not one apply: `apply_dataset_diff` updates changed
/// datasets sequentially, so an apply changing several of them can spend this
/// bound once per dataset.
const HOT_RELOAD_INITIAL_REFRESH_TIMEOUT: Duration = Duration::from_mins(5);

/// How often a read replica checks whether a table on its copy has completed its
/// initial load.
const REPLICA_INITIAL_LOAD_POLL: Duration = Duration::from_secs(1);

/// What a caller of [`Runtime::invalidate_cached_results_because`] is doing to the
/// dataset, which decides what the operator is told they will observe when the
/// invalidation itself fails.
#[derive(Clone, Copy, Debug)]
enum CacheInvalidation {
    /// The dataset stays configured and will be queryable again, though its contents
    /// may change. It may be unregistered while its replacement is registered, so this
    /// says nothing about whether the table stays in place.
    Reload,
    /// The dataset is being unloaded and stops being queryable.
    Unload,
}

/// The warning for a cached-results invalidation that failed — a degrade-and-continue
/// path, so this line is the only account an operator gets of why a removed or reloaded
/// dataset keeps answering.
///
/// A pure function so the wording is asserted rather than assumed: see
/// `a_failed_unload_invalidation_says_the_dataset_keeps_answering`.
fn cache_invalidation_warning(
    dataset: &TableReference,
    cause: CacheInvalidation,
    source: &dyn std::fmt::Display,
) -> String {
    match cause {
        CacheInvalidation::Reload => format!(
            "Dataset '{dataset}' is updating, but the results cached from its previous contents could not be invalidated, so queries may be answered from them until they expire. Cause: {source}"
        ),
        CacheInvalidation::Unload => format!(
            "Dataset '{dataset}' was unloaded, but the results cached from it could not be invalidated, so queries may keep being answered from the dataset that is no longer there until they expire. Cause: {source}"
        ),
    }
}

/// Warn an operator about what their dataset's or view's acceleration block asks for and
/// the runtime will not do as written: settings that `enabled: false` discards (#13514), and
/// the deprecated `acceleration.ready_state`, honoured but superseded by the component's own
/// `ready_state` (#13749).
///
/// Deliberately **not** in `DatasetBuilder`/`ViewBuilder`'s `TryFrom`, where both started.
/// Those conversions are not the load path: `datasets_iter` and `get_valid_views` run them on
/// every call to `get_valid_datasets`/`get_valid_views`, and `GET /v1/datasets`, every
/// accelerated component's `initialized_sources()` and the hot-reload comparison are among
/// those callers — each passing `LogErrors(false)` precisely to say "do not log from here".
/// A warning emitted inside the conversion therefore printed once per *call*, not once per
/// component. Emitting here puts both behind the same `log_errors` gate as the load errors
/// beside them, so they are tied to a load rather than to a read.
pub(crate) fn warn_about_acceleration_block(
    component: AcceleratedComponent,
    name: &str,
    acceleration: Option<&spicepod::acceleration::Acceleration>,
    log_errors: LogErrors,
) {
    if !log_errors.0 {
        return;
    }
    let Some(acceleration) = acceleration else {
        return;
    };

    // Both formatters escape the name: a *quoted* Spicepod identifier passes validation
    // carrying a newline, and would otherwise forge a second log line.
    let ignored = acceleration.fields_ignored_when_disabled();
    if !ignored.is_empty() {
        tracing::warn!(
            "{}",
            disabled_acceleration_warning(component, name, &ignored)
        );
    }

    // Reading the deprecated key is the point.
    #[expect(deprecated)]
    let sets_deprecated_ready_state = acceleration.ready_state.is_some();
    if sets_deprecated_ready_state {
        tracing::warn!("{}", deprecated_ready_state_warning(component, name));
    }
}

/// Warn about the snapshot settings of `app` that are ignored because acceleration
/// snapshots are disabled: the top-level `snapshots` section, and once for every
/// dataset with an enabled acceleration that sets them. A dataset that reads only
/// snapshots is left out: it fails to load with its own error.
pub(crate) fn warn_about_snapshot_settings(app: &App) {
    if app.snapshots.is_some() {
        tracing::warn!(
            "{}",
            runtime_acceleration::snapshot::disabled::section_ignored_warning()
        );
    }
    let datasets: Vec<&str> = app
        .datasets
        .iter()
        .filter(|dataset| {
            dataset.acceleration.as_ref().is_some_and(|acceleration| {
                acceleration.enabled && acceleration.sets_snapshot_settings()
            }) && crate::component::dataset::builder::snapshot_only_setting(dataset).is_none()
        })
        .map(|dataset| dataset.name.as_str())
        .collect();
    if let Some(warning) =
        runtime_acceleration::snapshot::disabled::snapshot_settings_ignored_warning(&datasets)
    {
        tracing::warn!("{warning}");
    }
}

/// Publish `dataset_acceleration_rows_superseded` at `0` for each reason a
/// refresh of `ds` can report, so the series exist before the first one. A
/// dataset whose refreshes report none gets no series.
fn seed_superseded_rows(ds: &Dataset, data_connector: &dyn DataConnector) {
    use util::session_state::SupersededReason;

    let Some(acceleration) = ds.acceleration.as_ref().filter(|a| a.enabled) else {
        return;
    };
    let refresh_mode = data_connector.resolve_refresh_mode(acceleration.refresh_mode);
    let reasons: &[SupersededReason] = match cayenne_key_rule(ds, acceleration, refresh_mode) {
        Some(KeyRule::NewestByTime(_)) => &[SupersededReason::Older, SupersededReason::Arrival],
        Some(KeyRule::LastArrival) => &[SupersededReason::Arrival],
        Some(KeyRule::ChangeOrder) | None => return,
    };
    for reason in reasons {
        metrics::acceleration::ROWS_SUPERSEDED.add(
            0,
            &[
                KeyValue::new("dataset", ds.name.to_string()),
                KeyValue::new("reason", reason.label()),
            ],
        );
    }
}

/// One sample of the startup `Dataset load summary` line: how many datasets have
/// finished their first load, how many failed it, and how many are still loading.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DatasetLoadSummary {
    pub(crate) ready: usize,
    pub(crate) unhealthy: usize,
    pub(crate) loading: usize,
    pub(crate) total: usize,
}

impl DatasetLoadSummary {
    /// Buckets each dataset by whether its first load has finished.
    ///
    /// `Ready` counts as ready, and so does `Refreshing` when `has_ever_been_ready`
    /// says the dataset was loaded before (see
    /// [`status::RuntimeStatus::has_dataset_ever_been_ready`]); a `Refreshing`
    /// dataset that never was is on its first load and counts as loading, alongside
    /// `Initializing`. `Error` counts as unhealthy. `Disabled`, `NotLoaded` and
    /// `ShuttingDown` fall into no bucket: the summary reports the progress of
    /// loads that are under way, and a dataset in one of those states has no load
    /// in flight to report, so it neither inflates the ready count nor keeps the
    /// sampler alive.
    pub(crate) fn from_statuses(
        statuses: &HashMap<TableReference, status::ComponentStatus>,
        has_ever_been_ready: impl Fn(&TableReference) -> bool,
    ) -> Self {
        let mut summary = Self {
            total: statuses.len(),
            ..Self::default()
        };
        for (dataset, current) in statuses {
            match current {
                status::ComponentStatus::Ready => summary.ready += 1,
                status::ComponentStatus::Refreshing if has_ever_been_ready(dataset) => {
                    summary.ready += 1;
                }
                status::ComponentStatus::Refreshing | status::ComponentStatus::Initializing => {
                    summary.loading += 1;
                }
                status::ComponentStatus::Error(_) => summary.unhealthy += 1,
                status::ComponentStatus::Disabled
                | status::ComponentStatus::NotLoaded
                | status::ComponentStatus::ShuttingDown => {}
            }
        }
        summary
    }

    /// The sampler stops once no dataset is still loading.
    pub(crate) fn is_settled(&self) -> bool {
        self.loading == 0
    }

    /// The line users watch for progress. Phrasing deliberately avoids "error"/"failed"
    /// so quickstart smoke tests that grep `spice.log` for those tokens don't get false
    /// positives on a healthy startup; real per-dataset failure is already logged at
    /// WARN level inside `load_dataset`.
    pub(crate) fn log_line(&self, elapsed_secs: u64) -> String {
        format!(
            "Dataset load summary (after {elapsed_secs}s): {}/{} ready, {} unhealthy, {} still initializing.",
            self.ready, self.total, self.unhealthy, self.loading
        )
    }
}

/// The OpenTelemetry signal the table a load of `dataset` registers stores, if any: a table
/// that takes no writes stores none.
fn stored_signal(
    dataset: &crate::component::dataset::DatasetSpec,
) -> Option<crate::otlp_datasets::OtlpSignal> {
    if !dataset.access().allows_write() {
        return None;
    }
    crate::dataconnector::sink::stores_of(dataset).map(|store| store.signal)
}

impl Runtime {
    /// Reports that `ds`'s configuration was refused: no retry loads it, only a new
    /// configuration ([`DatasetLoads::refuse`]).
    ///
    /// [`DatasetLoads::refuse`]: crate::init::dataset_loads::DatasetLoads::refuse
    pub(crate) fn refuse_dataset(&self, ds: &Dataset, message: String) {
        self.status.update_dataset(
            &ds.name,
            status::ComponentStatus::error_with_message(message),
        );
        self.dataset_loads.refuse(&ds.name);
    }

    /// Whether the installed declaration was refused, the last load was refused
    /// with no retry running ([`DatasetLoads::refuses`]), or the name is invalid.
    /// A definition rejected before any load is [`Self::rejects`].
    ///
    /// The refusal is kept apart from the dataset's status, which other components set
    /// `Ready` (a write to the table an edit left serving, a health check): that says nothing
    /// about whether the configuration its last load tried can load.
    ///
    /// [`DatasetLoads::refuses`]: crate::init::dataset_loads::DatasetLoads::refuses
    pub(crate) fn load_refused(&self, dataset: &str) -> bool {
        match Dataset::parse_table_reference(dataset) {
            Ok(name) => self.dataset_loads.refuses(&name),
            Err(_) => true,
        }
    }

    /// Whether the definition the spicepod gives the dataset it names `dataset` was rejected
    /// before any load, or names it with a name no dataset can take, so it never loads until
    /// it changes.
    pub(crate) fn rejects(&self, dataset: &str) -> bool {
        self.dataset_loads.rejects(dataset) || Dataset::parse_table_reference(dataset).is_err()
    }

    /// Whether a load of the dataset the spicepod names `dataset` is still running that may
    /// register a table storing `signal`, as one of the definition an edit replaced with one
    /// that was rejected ([`DatasetLoads::may_register_store`]).
    ///
    /// [`DatasetLoads::may_register_store`]: crate::init::dataset_loads::DatasetLoads::may_register_store
    pub(crate) fn may_register_store(
        &self,
        dataset: &str,
        signal: crate::otlp_datasets::OtlpSignal,
    ) -> bool {
        Dataset::parse_table_reference(dataset)
            .is_ok_and(|name| self.dataset_loads.may_register_store(&name, signal))
    }

    pub(crate) async fn load_datasets(self: Arc<Self>) {
        let app = {
            let _startup_snapshot = self.apply_app_lock.lock().await;
            let Some(app) = self.read_app().await else {
                self.dataset_loads.take_before_startup();
                return;
            };
            app
        };

        // Use the shared semaphore so that startup and on-demand loads share
        // the same `runtime.dataset_load_parallelism` budget.
        let semaphore = Arc::clone(&self.dataset_load_semaphore);

        // Before loading datasets, we must initialize views accelerators (if any).
        // This is required for acceleration federation for some engines (e.g. `DuckDB`).
        //
        // `LogErrors(true)` here, and `LogErrors(false)` in `load_views` below, because
        // the two validate the same views and only one of them may report: this pre-pass
        // is the one that always runs. The snapshot validation between here and
        // `load_views` returns early on failure, so reporting from `load_views` instead
        // loses every view's load error, its status update, and its
        // discarded-acceleration warning on exactly the startups that already went wrong.
        let valid_views = Arc::clone(&self).get_valid_views(&app, LogErrors(true));
        self.initialize_views_accelerators(&valid_views).await;

        // An apply must see startup loads registered before it can supersede
        // them. Serialize dataset initialization and dispatch, never the retries.
        // Read the current app under the lock: an apply may have completed
        // while the view accelerators initialized.
        let startup_apply = self.apply_app_lock.lock().await;
        let Some(app) = self.read_app().await else {
            self.dataset_loads.take_before_startup();
            return;
        };

        let valid_datasets = Arc::clone(&self).get_valid_datasets(&app, LogErrors(true));
        self.refuse_invalid_datasets(&app, &valid_datasets).await;
        // An apply can finish before startup reaches this lock. Only skip
        // registered or queued datasets that such an apply took over: an
        // arbitrary same-name catalog table is not this dataset's registration.
        let applied_before_startup = self.dataset_loads.take_before_startup();
        let startup_datasets: Vec<_> = valid_datasets
            .iter()
            .filter(|ds| {
                !applied_before_startup.contains(&resolve_table_reference(ds.name.clone()))
                    || (!self.dataset_loads.is_active(&ds.name) && !self.df.table_exists(&ds.name))
            })
            .cloned()
            .collect();

        // An executor runs the scheduler's spicepod, whose own startup logs these warnings.
        if self.df.cluster_config.effective_role() != Some(ClusterRole::Executor) {
            if let Some(warning) =
                runtime_state_location::scheduler_deprecation::scheduler_deprecation_warning(
                    &app.runtime,
                )
            {
                tracing::warn!("{warning}");
            }
            warn_about_snapshot_settings(&app);
        }

        let init_results = self
            .initialize_datasets_accelerators(&startup_datasets)
            .await;

        // Validate that no datasets with snapshots share acceleration files
        let initialized_sources: Vec<Arc<dyn AccelerationSource>> = valid_datasets
            .iter()
            .filter(|ds| match init_results.get(&ds.name) {
                Some(Err(err)) => retries_initialization(err),
                // A missing result was registered or queued by an apply before startup.
                Some(Ok(_)) | None => true,
            })
            .map(|ds| ds.clone_arc())
            .collect();
        if let Err(err) =
            validate_snapshot_paths(initialized_sources, &self.accelerator_engine_registry).await
        {
            tracing::error!("{err}");
            return;
        }

        // Keyed by resolved name, so a `localpod` path of `source`, `public.source`, or
        // `spice.public.source` finds the same parent. The value carries the dataset's own name
        // for the log line its task writes.
        let mut dataset_futures: HashMap<
            ResolvedTableReference,
            (TableReference, PendingDatasetLoad),
        > = HashMap::new();
        // Loads waiting on a snapshot's first publication, which component startup does not
        // wait for. Their tasks stay registered for cancellation on reload or shutdown.
        let mut background_roots = HashSet::new();
        let mut background_chains: Vec<(TableReference, PendingDatasetLoad)> = Vec::new();
        // Keyed by parent so several `localpod` datasets reading from one dataset all chain
        // behind the same load, rather than the first one consuming it.
        let mut localpod_by_parent: LocalpodLoadsByParent = HashMap::new();

        for ds in &startup_datasets {
            let bootstrap_status = match init_results.get(&ds.name) {
                Some(Ok(status)) => {
                    self.status
                        .update_dataset(&ds.name, status::ComponentStatus::Initializing);
                    status.clone()
                }
                // Error already logged in initialize_datasets_accelerators. The
                // dataset keeps its error status while its load task retries.
                Some(Err(err)) => {
                    let Some(bootstrap) = self.retried_initialization(ds, err) else {
                        self.accelerator_engine_registry
                            .dataset_will_not_open(&ds.name)
                            .await;
                        continue;
                    };
                    bootstrap
                }
                None => {
                    tracing::error!("Dataset {} missing from initialization results", ds.name);
                    continue;
                }
            };

            if let Some(parent) = localpod_parent(ds)
                && self.status.dataset_read_replica(&ds.name).is_none()
            {
                localpod_by_parent.entry(parent).or_default().push((
                    Arc::clone(ds),
                    bootstrap_status,
                    LocalpodRegistration::New,
                ));
                continue;
            }

            let pending = bootstrap_status.is_pending();
            let ds_clone = Arc::clone(ds);
            let cloned_self = Arc::clone(&self);
            let load_semaphore = Arc::clone(&semaphore);
            let load = self.dataset_loads.begin(&ds.name, stored_signal(ds));
            let future: PendingDatasetLoad = Box::pin(async move {
                cloned_self
                    .load_dataset(ds_clone, bootstrap_status, load_semaphore, load)
                    .await;
            });
            let resolved = resolve_table_reference(ds.name.clone());
            let future = if pending {
                background_roots.insert(resolved.clone());
                self.track_snapshot_bootstrap(&ds.name, future).await
            } else {
                future
            };
            dataset_futures.insert(resolved, (ds.name.clone(), future));
        }

        // The startup datasets whose loads can wait for another instance to stop writing the
        // acceleration, for as long as both run: component startup does not wait for these
        // either. A `localpod` chain with one of them runs in the background whole.
        let mut awaiting_writer: HashSet<ResolvedTableReference> = init_results
            .iter()
            .filter(|(_, result)| result.as_ref().is_err_and(awaits_writer))
            .map(|(name, _)| resolve_table_reference(name.clone()))
            .collect();
        for (parent, children) in &localpod_by_parent {
            if !dataset_futures.contains_key(parent) {
                continue;
            }
            for (child, _, _) in children {
                let chain = localpod_chain(child, &localpod_by_parent);
                if awaiting_writer.contains(parent)
                    || chain.iter().any(|name| awaiting_writer.contains(name))
                {
                    awaiting_writer.extend(chain);
                }
            }
        }

        // Each `localpod` dataset loads after the dataset it reads from, and a `localpod`
        // dataset reading from another `localpod` dataset loads after that one, so every chain
        // hangs off the load of a non-`localpod` dataset.
        // The done-token of each startup dataset that loads in a chain: the parent of
        // each chain, and every `localpod` dataset in it, unless the chain waits on a
        // snapshot. Each is cancelled when that dataset's own load ends, not when the
        // chain does, so a view waits only for the datasets it reads.
        let mut chain_done: HashMap<ResolvedTableReference, CancellationToken> = HashMap::new();
        let roots: Vec<_> = localpod_by_parent
            .extract_if(|parent, _| dataset_futures.contains_key(parent))
            .collect();
        for (parent, children) in roots {
            let parent_background = background_roots.contains(&parent);
            // Signalled once the parent's load ends, however it ends, so a chain running in
            // the background starts only after its parent.
            let parent_done = tokio_util::sync::CancellationToken::new();
            if !parent_background {
                chain_done.insert(parent.clone(), parent_done.clone());
            }
            let mut chains = Vec::new();
            for (ds, bootstrap_status, registration) in children {
                let background = parent_background
                    || localpod_chain_pending(&ds, &bootstrap_status, &localpod_by_parent);
                let name = ds.name.clone();
                let awaits_writer =
                    awaiting_writer.contains(&resolve_table_reference(name.clone()));
                let chain = Arc::clone(&self).localpod_load_chain(
                    ds,
                    bootstrap_status,
                    &mut localpod_by_parent,
                    ReplacesRegistration::No,
                    registration,
                    (!background).then_some(&mut chain_done),
                );
                if background || awaits_writer {
                    let parent_done = parent_done.clone();
                    let chain: PendingDatasetLoad = Box::pin(async move {
                        parent_done.cancelled().await;
                        chain.await;
                    });
                    let chain = self.track_snapshot_bootstrap(&name, chain).await;
                    background_chains.push((name, chain));
                } else {
                    chains.push(chain);
                }
            }
            if let Some((_, parent_future)) = dataset_futures.get_mut(&parent) {
                let parent_load = std::mem::replace(parent_future, Box::pin(async {}));
                *parent_future = Box::pin(async move {
                    {
                        let _parent_done = parent_done.drop_guard();
                        parent_load.await;
                    }
                    join_all(chains).await;
                });
            }
        }

        // Whatever is still queued has no chain to a dataset that is loading: its parent is
        // not configured, failed to initialize, or is part of a `localpod` cycle.
        for (ds, _, _) in localpod_by_parent.into_values().flatten() {
            let path_table_ref = TableReference::parse_str(ds.path());
            tracing::error!(
                "Failed to load localpod dataset '{}': Parent dataset '{}' doesn't exist. \
                Ensure the '{}' dataset is configured in the Spicepod.",
                ds.name,
                path_table_ref,
                path_table_ref
            );
            self.status.update_dataset(
                &ds.name,
                status::ComponentStatus::error_with_message(format!(
                    "Parent dataset '{path_table_ref}' doesn't exist"
                )),
            );
        }

        let mut spawned_tasks = vec![];
        let dispatched = dataset_futures.len() + background_chains.len();

        // Signalled when a startup dataset's load task ends, however it ends, so
        // each view waits only on the datasets it reads from rather than on every
        // dataset in the Spicepod: one dataset still retrying must not keep views
        // over healthy datasets from registering.
        let mut dataset_done = chain_done;
        for (resolved, (ds, dataset_load_future)) in dataset_futures {
            let background = background_roots.contains(&resolved);
            let joined = !background && !awaiting_writer.contains(&resolved);
            let done = if background {
                None
            } else {
                let token = dataset_done.entry(resolved).or_default().clone();
                Some(token)
            };
            let handle = tokio::spawn(async move {
                let _done = done.map(CancellationToken::drop_guard);
                tracing::info!("Dataset {ds} initializing...");
                dataset_load_future.await;
            });
            // A reader's first publication, and another instance that writes the
            // acceleration, are independent of component startup.
            if joined {
                spawned_tasks.push(handle);
            }
        }
        for (ds, chain) in background_chains {
            tokio::spawn(async move {
                tracing::info!("Dataset {ds} initializing...");
                chain.await;
            });
        }

        // Aggregate startup summary so users see "3/5 queued, 2 skipped at init" at a glance
        // instead of having to piece that together from per-dataset warnings. `dispatched`
        // is the number of spawned load tasks, which can be less than the number of
        // datasets that will load because localpod datasets are chained behind their
        // parent dataset's task. Wording avoids the words "failed" / "error" so it
        // doesn't trip quickstart CI checks that grep spice.log for those tokens as a
        // sentinel for real failures.
        let init_skipped = init_results
            .values()
            .filter(|result| {
                result
                    .as_ref()
                    .is_err_and(|err| !retries_initialization(err))
            })
            .count();
        let total = startup_datasets.len();
        if total > 0 {
            tracing::info!(
                "Loading datasets: {dispatched} tasks dispatched, {init_skipped} skipped at accelerator init (of {total} total; localpod datasets may be chained)."
            );
        }

        // Spawn a best-effort follow-up summary that samples the status registry every
        // 30s until every dataset has finished its first load or failed it, so users
        // see periodic progress on slow-loading pods without having to query
        // /v1/datasets. Uses the runtime's shutdown token so a ctrl-c stops the sampler
        // cleanly. Skipped when there are no datasets at all so we don't spawn a timer
        // that would just no-op.
        if total > 0 {
            let status_handle = Arc::clone(&self.status);
            let shutdown_token = self.status.shutdown_token();
            tokio::spawn(async move {
                let mut elapsed_secs = 0u64;
                loop {
                    tokio::select! {
                        () = tokio::time::sleep(std::time::Duration::from_secs(30)) => {}
                        () = shutdown_token.cancelled() => return,
                    }
                    elapsed_secs += 30;
                    let statuses = status_handle.get_dataset_statuses();
                    if statuses.is_empty() {
                        return;
                    }
                    let summary = DatasetLoadSummary::from_statuses(&statuses, |dataset| {
                        status_handle.has_dataset_ever_been_ready(dataset)
                    });
                    tracing::info!("{}", summary.log_line(elapsed_secs));
                    if summary.is_settled() {
                        return;
                    }
                }
            });
        }

        // Views are loaded as soon as the datasets each one reads from have loaded,
        // not after every dataset has: a dataset that keeps failing must only hold
        // back the views that depend on it.
        let view_tasks = Arc::clone(&self).load_views(&app, &dataset_done, &awaiting_writer);
        drop(startup_apply);

        let _ = join_all(spawned_tasks).await;
        let _ = join_all(view_tasks).await;
    }

    /// Declares to the startup check of `runtime.state.location` what the
    /// Spicepod's accelerated datasets and views keep in the location, so the
    /// check's log line names it. Each records its state itself only once it
    /// opens the location, after the check has passed; this runs before any of
    /// them loads, and before catalogs, whose loads can retry indefinitely.
    /// Does nothing until the Spicepod and the check exist.
    pub(crate) async fn declare_location_state(self: &Arc<Self>) {
        let Some(check) = self.state_location_check() else {
            return;
        };
        let Some(app) = self.read_app().await else {
            return;
        };
        let datasets = Arc::clone(self).get_valid_datasets(&app, LogErrors(false));
        let views = Arc::clone(self).get_valid_views(&app, LogErrors(false));
        let sources = datasets
            .iter()
            .map(|ds| ds.as_ref() as &dyn AccelerationSource)
            .chain(
                views
                    .iter()
                    .map(|validated| validated.view.as_ref() as &dyn AccelerationSource),
            );
        let mut features = Vec::new();
        for source in sources {
            let Some(acceleration) = source.acceleration().filter(|acc| acc.enabled) else {
                continue;
            };
            if let Some(accelerator) = self
                .accelerator_engine_registry
                .get_accelerator_engine(acceleration.engine)
                .await
            {
                features.extend(accelerator.location_state(source).await);
            }
        }
        check.declare(features);
    }

    /// Returns a list of valid datasets from the given App, skipping any that fail to parse and logging an error for them.
    #[must_use]
    pub fn get_valid_datasets(
        self: Arc<Self>,
        app: &Arc<App>,
        log_errors: LogErrors,
    ) -> Vec<Arc<Dataset>> {
        app.datasets
            .iter()
            .map(|ds| (self.dataset_from_spicepod(app, ds), ds))
            .filter_map(|(ds, spicepod_ds)| match ds {
                Ok(ds) => {
                    warn_about_acceleration_block(
                        AcceleratedComponent::Dataset,
                        &spicepod_ds.name,
                        spicepod_ds.acceleration.as_ref(),
                        log_errors,
                    );
                    Some(Arc::new(ds))
                }
                Err(e) => {
                    if log_errors.0 {
                        metrics::datasets::LOAD_ERROR.add(1, &[]);
                        tracing::error!(dataset = &spicepod_ds.name, "{e}");
                    }
                    None
                }
            })
            .collect()
    }

    /// Resolve the accelerated dataset named `table_ref` and, if a write carrying new
    /// columns (`target_schema`) arrives, evolve its accelerator schema in place per the
    /// dataset's `on_schema_change` policy. This is the entrypoint the OpenTelemetry
    /// metrics ingest path uses to admit new metric dimensions.
    ///
    /// Returns `Ok(Some(schema))` when the caller must rebuild its batch against `schema`
    /// before writing — either because an evolution was just applied, or because the
    /// accelerator schema is already a superset (e.g. a concurrent writer evolved it, or
    /// the change was a no-op) and the batch must still match its canonical field order.
    /// Returns `Ok(None)` when nothing was evolved — unknown dataset, no acceleration, a
    /// `block`/`fail` policy, or an unsupported/incompatible change. In every `Ok(None)`
    /// case the caller's write proceeds unchanged.
    pub async fn evolve_accelerated_schema_for_write(
        self: &Arc<Self>,
        table_ref: &TableReference,
        target_schema: &arrow_schema::SchemaRef,
    ) -> std::result::Result<Option<arrow_schema::SchemaRef>, crate::datafusion::Error> {
        let Some(app) = self.read_app().await else {
            return Ok(None);
        };
        let Some(dataset) = Arc::clone(self)
            .get_valid_datasets(&app, LogErrors(false))
            .into_iter()
            .find(|ds| &ds.name == table_ref)
        else {
            return Ok(None);
        };

        self.df
            .evolve_and_rebind_accelerated_schema(&dataset, self.secrets(), target_schema)
            .await
    }

    /// The acceleration checkpoint schema for the dataset named `table_ref`, or `None` when
    /// there is no such dataset or no persisted checkpoint. The OpenTelemetry ingest uses this
    /// to build a metric batch against the stored (wide) schema when the dataset is not yet
    /// registered — e.g. a `sink` dataset parked until its first write after a restart — so a
    /// data point that omits a NULL dimension still materializes every stored column instead
    /// of a narrower batch the write would reject.
    pub async fn accelerated_checkpoint_schema(
        self: &Arc<Self>,
        table_ref: &TableReference,
    ) -> Option<arrow_schema::SchemaRef> {
        let app = self.read_app().await?;
        let dataset = Arc::clone(self)
            .get_valid_datasets(&app, LogErrors(false))
            .into_iter()
            .find(|ds| &ds.name == table_ref)?;
        crate::dataconnector::sink::accelerated_checkpoint_schema(&dataset).await
    }

    fn dataset_from_spicepod(
        self: &Arc<Self>,
        app: &Arc<App>,
        declaration: &spicepod::component::dataset::Dataset,
    ) -> Result<Dataset> {
        let builder = DatasetBuilder::try_from(declaration.clone())?;
        let dataset = builder.name.to_string();
        builder
            .with_app(Arc::clone(app))
            .with_runtime(Arc::clone(self))
            .build()
            .context(UnableToBuildDatasetSnafu { dataset })
    }

    async fn load_dataset_connector(&self, ds: Arc<Dataset>) -> Result<Arc<dyn DataConnector>> {
        self.dataset_loads.attempting(&ds.name);
        self.build_dataset_connector(Arc::clone(&ds))
            .await
            .map_err(|err| self.report_connector_failure(&ds, err))
    }

    /// Builds `ds`'s connector and registers the component metrics it offers.
    async fn build_dataset_connector(&self, ds: Arc<Dataset>) -> Result<Arc<dyn DataConnector>> {
        let data_connector = self.get_dataconnector_from_dataset(Arc::clone(&ds)).await?;
        Self::register_connector_metrics(&ds, &data_connector);
        Ok(data_connector)
    }

    /// Reports a dataset's connector construction failure and returns the error to
    /// propagate.
    ///
    /// This is the only failure connector construction raises, and reporting it is
    /// owned here: the component status, the `LOAD_ERROR` count, and one log line
    /// at the level the failure's permanence warrants. Callers -- both
    /// `try_load_dataset_once` and the hot-reload path in `update_dataset` --
    /// propagate it without reporting it again, so one failure is counted once and
    /// writes one status. See #12365.
    fn report_connector_failure(&self, ds: &Dataset, err: Error) -> Error {
        let spaced_tracer = Arc::clone(&self.spaced_tracer);
        let ds_name = &ds.name;
        let message = load_failure_status(ds, &err.to_string());
        let permanent = is_permanent_dataset_failure(&err);
        if permanent {
            self.refuse_dataset(ds, message);
        } else {
            self.status.update_dataset(
                ds_name,
                status::ComponentStatus::error_with_message(message),
            );
        }
        metrics::datasets::LOAD_ERROR.add(1, &[]);
        if permanent {
            error_spaced!(
                spaced_tracer,
                key = refusal_log_key(ds_name, &err.to_string()),
                "Error initializing dataset {}. {err}",
                ds_name.to_quoted_string()
            );
            return PermanentDatasetFailureSnafu {
                dataset: ds_name.clone(),
                reason: err.to_string(),
            }
            .build();
        }
        warn_spaced!(
            spaced_tracer,
            "Error initializing dataset {}. {err}",
            ds_name.table()
        );
        crate::Error::UnableToInitializeDataConnector { source: err.into() }
    }

    /// Registers the component metrics `data_connector` offers for `ds`.
    fn register_connector_metrics(ds: &Dataset, data_connector: &Arc<dyn DataConnector>) {
        let source = ds.source();
        // Register component metrics for this dataset.
        if let Some(metrics_provider) = data_connector.metrics_provider() {
            let enabled_metrics = ds.metrics.enabled_metrics();
            let instance_name = ds.name.to_string();

            for metric in metrics_provider.available_metrics() {
                let explicitly_disabled = ds.metrics.metrics.iter().any(|configured_metric| {
                    configured_metric.name == metric.name && !configured_metric.enabled
                });
                let user_enabled = enabled_metrics.iter().any(|m| m == metric.name);
                if explicitly_disabled || (!metric.auto_register && !user_enabled) {
                    continue;
                }
                if let Err(e) =
                    register_component_metric(&metrics_provider, *metric, &instance_name)
                {
                    tracing::error!("Unable to register component metric {}: {}", metric.name, e);
                }
            }

            // Warn about user-enabled metrics that don't exist on this connector.
            for name in &enabled_metrics {
                if metrics_provider.get_metric(name).is_none() {
                    tracing::warn!("Metric {name} not available in {source}");
                }
            }
        } else if ds.metrics.has_enabled_metrics() {
            let enabled_metrics = ds.metrics.enabled_metrics();
            tracing::warn!(
                "Dataset {} does not support metrics. Skipping metric registration for {}.",
                ds.name,
                enabled_metrics.join(", ")
            );
        }
    }

    async fn stored_replica_table(
        &self,
        ds: &Dataset,
    ) -> std::result::Result<
        data_accelerator_api::StoredReplicaTable,
        data_accelerator_api::StoredReplicaTableError,
    > {
        use data_accelerator_api::StoredReplicaTable;
        let Some(settings) = ds
            .acceleration
            .as_ref()
            .filter(|a| a.enabled && a.engine == Engine::Cayenne)
        else {
            return Ok(StoredReplicaTable::NotReplicated);
        };
        if self.state_location_check().is_none() {
            return Ok(StoredReplicaTable::NotReplicated);
        }
        let accelerator = self
            .accelerator_engine_registry
            .get_accelerator_engine(settings.engine)
            .await
            .ok_or(data_accelerator_api::StoredReplicaTableError::Unsupported)?;
        accelerator.stored_replica_table(ds, &ds.from).await
    }

    fn report_replica_load_error(
        &self,
        ds: &Dataset,
        source: data_accelerator_api::StoredReplicaTableError,
    ) -> Error {
        let message = replica_dataset_load_error_message(&ds.name.to_string(), &source);
        self.status.update_dataset(
            &ds.name,
            status::ComponentStatus::error_with_message(&message),
        );
        warn_spaced!(
            self.spaced_tracer,
            key = load_failure_log_key(&ds.name),
            "{message}"
        );
        Error::StoredReplicaTable {
            dataset: ds.name.clone(),
            source,
        }
    }

    async fn load_replica_dataset(
        &self,
        ds: &Dataset,
        stored: std::result::Result<
            data_accelerator_api::StoredReplicaTable,
            data_accelerator_api::StoredReplicaTableError,
        >,
    ) -> Result<()> {
        use data_accelerator_api::StoredReplicaTable;
        let mut stored = stored;
        // Not left to the load's retries, which back off to minutes: the initial load
        // can take long, and the dataset is ready as soon as it has arrived.
        while let Ok(StoredReplicaTable::AwaitingInitialLoad {
            recorded_address,
            configured_address,
        }) = stored
        {
            self.report_replica_not_arrived(ds, recorded_address, configured_address);
            tokio::time::sleep(REPLICA_INITIAL_LOAD_POLL).await;
            stored = self.stored_replica_table(ds).await;
        }
        match stored.map_err(|source| self.report_replica_load_error(ds, source))? {
            StoredReplicaTable::Present {
                schema,
                primary_key,
                recorded_address,
            } => {
                let replaces_table = self.df.table_exists(&ds.name);
                self.df
                    .register_read_replica(
                        ds,
                        schema,
                        primary_key,
                        recorded_address,
                        self.secrets(),
                    )
                    .await
                    .inspect_err(|source| {
                        warn_spaced!(
                            self.spaced_tracer,
                            key = load_failure_log_key(&ds.name),
                            "{source}"
                        );
                    })
                    .map_err(|source| Error::UnableToCreateAcceleratedTable {
                        dataset: ds.name.clone(),
                        source: Box::new(source),
                    })?;
                if replaces_table {
                    self.df.clear_cached_plans().await;
                    self.invalidate_cached_results_for(&ds.name).await;
                } else {
                    metrics::datasets::COUNT.add(1, &[KeyValue::new("engine", "cayenne")]);
                }
                Ok(())
            }
            StoredReplicaTable::NotArrived {
                recorded_address,
                configured_address,
            }
            | StoredReplicaTable::AwaitingInitialLoad {
                recorded_address,
                configured_address,
            } => Err(self.report_replica_not_arrived(ds, recorded_address, configured_address)),
            StoredReplicaTable::NotReplicated => Ok(()),
        }
    }

    /// Reports that a copy does not hold `ds` to serve yet, and returns the error to
    /// retry its load with.
    fn report_replica_not_arrived(
        &self,
        ds: &Dataset,
        recorded_address: Arc<str>,
        configured_address: String,
    ) -> Error {
        let error = Error::ReplicaTableNotArrived {
            dataset: ds.name.clone(),
            configured_address,
        };
        let message = error.to_string();
        if self.status.dataset_waiting_for_arrival(&ds.name).is_none() {
            tracing::info!("{message}");
        }
        self.status
            .set_dataset_read_replica(&ds.name, recorded_address, Some(message));
        if !self.df.table_exists(&ds.name) {
            self.status
                .update_dataset(&ds.name, status::ComponentStatus::Initializing);
        }
        error
    }

    async fn try_load_dataset_once(
        &self,
        ds: Arc<Dataset>,
        bootstrap_status: impl Into<AcceleratorBootstrap>,
        load_semaphore: Option<Arc<Semaphore>>,
    ) -> Result<()> {
        let bootstrap_status = bootstrap_status.into();
        let spaced_tracer = Arc::clone(&self.spaced_tracer);

        preflight_dataset(&ds, self.role(), &self.status, &spaced_tracer)?;

        let stored = self.stored_replica_table(&ds).await;
        if !matches!(
            stored,
            Ok(data_accelerator_api::StoredReplicaTable::NotReplicated)
        ) {
            return self.load_replica_dataset(&ds, stored).await;
        }

        // Deferred path. Each connector factory decides via
        // `static_schema()` whether the dataset can be registered
        // without contacting the source. If the factory returns a
        // schema AND the runtime-side gate (read-only,
        // on_registration, no embeddings/FTS) passes, register a
        // placeholder and skip eager connector construction. The
        // resolver hook in `datafusion::create_logical_plan` will
        // trigger `ensure_ready` on first reference.
        if bootstrap_status.is_none()
            && self.is_deferral_eligible(&ds)
            && let Some(deferred_schema) = self.try_static_schema_for_dataset(&ds).await
        {
            let runtime = ds.runtime();
            let runtime_for_lazy = Arc::clone(&runtime);
            let ds_for_lazy = Arc::clone(&ds);
            let connector_builder: crate::init::dataset_initialization::LazyConnectorBuilder =
                Box::new(move || {
                    let runtime = Arc::clone(&runtime_for_lazy);
                    let ds = Arc::clone(&ds_for_lazy);
                    Box::pin(async move {
                        runtime
                            .get_dataconnector_from_dataset(ds)
                            .await
                            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
                    })
                });

            let init = crate::init::dataset_initialization::DatasetInitialization::plan_deferred(
                Arc::clone(&ds),
                Arc::clone(&runtime),
                connector_builder,
                Arc::clone(&deferred_schema),
                bootstrap_status,
                load_semaphore,
            );

            tracing::info!(
                dataset = %ds.name,
                "Registering dataset as deferred (placeholder); source will be contacted on first query."
            );
            return runtime
                .df
                .register_deferred_dataset(Arc::clone(&ds), init, deferred_schema)
                .await
                .map_err(|source| crate::Error::UnableToAttachDataConnector {
                    source: Box::new(source),
                    data_connector: ds.source().to_string(),
                    connector_component: crate::dataconnector::ConnectorComponent::from(
                        ds.as_ref(),
                    ),
                });
        }

        let connector_start = Instant::now();
        let connector =
            if !bootstrap_status.is_pending() && Self::serves_existing_acceleration(&ds).await {
                // Served from its existing acceleration at once; the real connector is
                // built in the background, so the source's state never holds the dataset.
                Self::reconnecting_connector(&ds)
            } else {
                // `load_dataset_connector` owns reporting for this failure -- the
                // status, the `LOAD_ERROR` count, and a log line at the level its
                // permanence warrants -- and raises no other error, so propagating it
                // unreported leaves nothing unreported (#12365). Its reporting is
                // unconditional, including during teardown, so this path needs no
                // `is_shutdown()` guard of its own to keep the count at one.
                self.load_dataset_connector(Arc::clone(&ds)).await?
            };
        tracing::debug!(dataset = %ds.name, duration_ms = connector_start.elapsed().as_millis(), "Dataset connector created");

        // Check shutdown between connector load and registration.
        if self.status.is_shutdown() {
            return Err(crate::Error::UnableToInitializeDataConnector {
                source: "Runtime is shutting down".into(),
            });
        }

        let runtime = ds.runtime();
        DatasetInitialization::plan_eager(
            ds,
            runtime,
            connector,
            bootstrap_status,
            load_semaphore,
            None,
        )
        .initialize()
        .await
        .map(|_ready| ())
    }

    /// Deferral eligibility check: the runtime-side gate that
    /// complements per-factory `static_schema()`. Centralized here so
    /// future extensions (write-back, replication) can extend the gate
    /// without touching the planning value type.
    #[expect(clippy::unused_self)]
    fn is_deferral_eligible(&self, ds: &Dataset) -> bool {
        use crate::component::dataset::ReadyState;
        if ds.access().allows_write() {
            return false;
        }
        if ds.ready_state != ReadyState::OnRegistration {
            return false;
        }
        if ds.has_embeddings() || ds.has_full_text_column() {
            // EmbeddingConnector and FullTextConnector wrap the
            // connector with extra state that the deferred path does
            // not yet support — keep these on the eager path even
            // when acceleration is enabled.
            return false;
        }
        if ds.acceleration.as_ref().is_some_and(|a| a.enabled) {
            // Accelerated deferred datasets are eligible. The
            // Lazy+Known initialize branch builds the connector
            // lazily and then hands off to the eager bring-up path
            // (register_loaded_dataset) which constructs the
            // AcceleratedTable, kicks off refresh, registers with the
            // health monitor, and so on. The placeholder is
            // overwritten by `register_loaded_dataset` and the pending
            // bookkeeping is cleared after the swap completes.
            return true;
        }
        true
    }

    /// Caller must set `status::update_dataset(...` before calling `load_dataset`. This function will set error/ready statuses appropriately.
    ///
    /// The `load_semaphore` limits concurrent schema inference via
    /// `read_provider` so that `dataset_load_parallelism` controls how many
    /// datasets query the source for schema at the same time. Connector
    /// creation and `DataFusion` registration run outside the permit.
    ///
    /// `load` is taken from `dataset_loads` when the load is queued, not when it
    /// starts, so a load queued behind another (a `localpod` dataset behind its
    /// parent) can be superseded while it waits.
    async fn load_dataset(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        bootstrap_status: AcceleratorBootstrap,
        load_semaphore: Arc<Semaphore>,
        load: DatasetLoad,
    ) {
        let shutdown_token = self.status.shutdown_token();
        // A dataset that reads snapshots has no acceleration to load them into until
        // the engine that created them is known, which only their metadata says.
        // Outside the supersede scope below: a supersede waits for a restore that has
        // started rather than dropping it (see `dataset_loads`), and the resolution
        // stops on its own while it is only waiting.
        let (ds, bootstrap_status) = if ds.is_pending_snapshot_source() {
            let resolved = tokio::select! {
                resolved = self.resolve_snapshot_source(&ds, &load_semaphore, &load) => resolved,
                () = shutdown_token.cancelled() => None,
            };
            let Some(resolved) = resolved else {
                return;
            };
            resolved
        } else {
            (ds, bootstrap_status)
        };
        let load_fut = async {
            let pending = bootstrap_status.is_pending();
            let bootstrap_status = if pending
                && ds.ready_state == crate::component::dataset::ReadyState::OnRegistration
                && !self.df.table_exists(&ds.name)
            {
                // Source fallback must not open the acceleration file. Race it with
                // the restore so an unavailable source cannot delay a publication.
                // It holds no storage generation, so it cannot reinitialize the one
                // the restore writes under.
                let fallback = self.load_dataset_with_retry(
                    Arc::clone(&ds),
                    bootstrap_status.source_fallback(),
                    Arc::clone(&load_semaphore),
                    &load,
                );
                let restore = bootstrap_status.complete();
                tokio::pin!(restore);
                tokio::select! {
                    status = &mut restore => status,
                    () = fallback => restore.await,
                }
            } else {
                bootstrap_status.complete().await
            };
            let restored = pending && bootstrap_status.is_bootstrapped();
            if restored && ds.is_snapshot_source() && self.refuses_projected_publisher(&ds).await {
                return;
            }
            // Rows restored from an acceleration snapshot are not the rows an append
            // cursor saved here before describes.
            if bootstrap_status.is_bootstrapped() {
                self.clear_append_cursor(&ds).await;
            }
            self.load_dataset_with_retry(Arc::clone(&ds), bootstrap_status, load_semaphore, &load)
                .await;
            if restored {
                self.df.clear_cached_plans().await;
                self.invalidate_cached_results_for(&ds.name).await;
            }
        };

        // Use tokio::select! so that backoff sleeps inside `retry` are immediately
        // interrupted when the runtime begins shutting down (e.g. on ctrl-c), or
        // when a Spicepod change supersedes this load. Dropping `load_fut` there
        // drops any attempt in progress, which releases the attempt lock that
        // `DatasetLoads::supersede` waits for before the change applies.
        tokio::select! {
            () = load_fut => {},
            () = shutdown_token.cancelled() => {},
            () = load.superseded() => {},
        }
    }

    /// Reject each dataset of `app` missing from `valid` (its definition is
    /// invalid, or its name is not one a dataset can take), and tell the
    /// accelerator engines it will not open, unless a table for it is still
    /// registered, as one a Spicepod edit made invalid keeps serving. Datasets
    /// an engine writes together with it then stop waiting for it. A load of
    /// the definition a rejected one replaces that is still running goes on, as
    /// it may yet register a table that keeps serving; the rejected definition
    /// holds back no OpenTelemetry export meanwhile ([`Self::refuses`]).
    async fn refuse_invalid_datasets(&self, app: &App, valid: &[Arc<Dataset>]) {
        let opening: HashSet<&TableReference> = valid.iter().map(|ds| &ds.name).collect();
        let mut rejected = HashSet::new();
        for spicepod_ds in &app.datasets {
            let name = Dataset::parse_table_reference(&spicepod_ds.name).ok();
            if name.as_ref().is_some_and(|name| opening.contains(name)) {
                continue;
            }
            // Its definition does not load until it changes.
            rejected.insert(spicepod_ds.name.clone());
            let Some(name) = name else {
                continue;
            };
            if !self.df.table_exists(&name) {
                self.accelerator_engine_registry
                    .dataset_will_not_open(&name)
                    .await;
            }
        }
        self.dataset_loads.reject_definitions(rejected);
    }

    async fn load_dataset_with_retry(
        self: &Arc<Self>,
        ds: Arc<Dataset>,
        bootstrap_status: AcceleratorBootstrap,
        load_semaphore: Arc<Semaphore>,
        load: &DatasetLoad,
    ) {
        // Why a dataset with an acceleration on disk is not served from it, logged
        // once when its first attempt fails. Not before: a source that is reached only
        // when it is read (HTTP, S3) can fail after the dataset is already served
        // from its acceleration, and then it does not wait.
        let waits_for_source = parking_lot::Mutex::new(match Self::waits_for_source_reason(&ds) {
            Some(reason)
                if self.status.dataset_read_replica(&ds.name).is_none()
                    && !bootstrap_status.is_pending()
                    && crate::dataconnector::sink::recorded_checkpoint_schema(&ds)
                        .await
                        .is_some() =>
            {
                Some(waits_for_source_message(&ds.name, &reason))
            }
            _ => None,
        });

        // Capped at 300 s, jitter included.
        let retry_strategy = FibonacciBackoffBuilder::new()
            .max_retries(None)
            .max_duration(Some(Duration::from_secs(300)))
            .build();
        // A failed reload keeps its last registration until initialization
        // succeeds. Remember the replacement across load attempts, including
        // an unload that fails after initialization has succeeded.
        let replacement_pending =
            bootstrap_status.needs_reinitialization() && self.df.table_exists(&ds.name);
        let bootstrap_status = tokio::sync::Mutex::new((bootstrap_status, replacement_pending));
        // Set while the load waits for this instance to write the acceleration.
        let awaited_writer = parking_lot::Mutex::new(None);
        let writer_backoff = parking_lot::Mutex::new(retry_strategy.clone());
        let outcome = retry(retry_strategy, || async {
            let awaited = awaited_writer.lock().take();
            if let Some((writes, at_most)) = awaited {
                writes_or_elapsed(writes, at_most).await;
            }
            if self.status.is_shutdown() {
                return Err(RetryError::permanent(
                    crate::Error::UnableToInitializeDataConnector {
                        source: "Runtime is shutting down".into(),
                    },
                ));
            }

            // A Spicepod change replaced or removed this configuration while the
            // attempt waited to start, so it must not register.
            let Some(_attempt) = load.start_attempt().await else {
                return Err(RetryError::permanent(
                    crate::Error::UnableToInitializeDataConnector {
                        source: "Dataset configuration was replaced".into(),
                    },
                ));
            };

            let mut state = bootstrap_status.lock().await;
            let (bootstrap, replacement_pending) = &mut *state;
            if bootstrap.needs_reinitialization() {
                // Initialization takes a load permit, as a catalog table's first one does,
                // so a recovery stays inside `runtime.dataset_load_parallelism`. The permit
                // is released before the load below takes its own.
                let result = {
                    let Ok(_init_permit) = load_semaphore.acquire().await else {
                        return Err(RetryError::permanent(
                            crate::Error::UnableToInitializeDataConnector {
                                source: "The dataset load semaphore is closed".into(),
                            },
                        ));
                    };
                    self.initialize_datasets_accelerators(std::slice::from_ref(&ds))
                        .await
                        .remove(&ds.name)
                };
                let Some(result) = result else {
                    return Err(RetryError::permanent(
                        crate::Error::UnableToInitializeDataConnector {
                            source: "Missing accelerator bootstrap result".into(),
                        },
                    ));
                };
                match result {
                    // A replacement keeps its serving table until its restore completes.
                    Ok(initialized) => {
                        *bootstrap = if *replacement_pending {
                            // Keep serving until a pending snapshot can replace it.
                            initialized.complete().await
                        } else {
                            initialized.restore_once().await
                        };
                        if bootstrap.is_bootstrapped() {
                            self.clear_append_cursor(&ds).await;
                        }
                    }
                    Err(err) => {
                        // An initialization failure is retried as at startup: only while
                        // the store cannot be reached or another instance writes the
                        // acceleration. One the store's recovery reveals,
                        // such as a configuration error or refused credentials, is final.
                        if matches!(err, Error::AcceleratorInitializationFailed { .. })
                            && !retries_initialization(&err)
                        {
                            return Err(RetryError::permanent(err));
                        }
                        // The failed `initialize_accelerator` revoked the owner this
                        // attempt held. Keep an owned reinitialization intent, so the
                        // next attempt initializes again rather than loading with the
                        // revoked bootstrap.
                        if !bootstrap.needs_reinitialization() {
                            *bootstrap = self.df.awaiting_accelerator_reinitialization(&ds.name);
                        }
                        if awaits_writer(&err)
                            && let Some(writes) = self.awaited_writer(&ds).await
                            && let Some(at_most) = writer_backoff.lock().next_duration()
                        {
                            // The next attempt does its own waiting, which a takeover ends.
                            *awaited_writer.lock() = Some((writes, at_most));
                            return Err(RetryError::Transient {
                                err,
                                retry_after: Some(Duration::ZERO),
                            });
                        }
                        return Err(RetryError::transient(err));
                    }
                }
            }
            if *replacement_pending {
                if !Arc::clone(self)
                    .remove_dataset_with_bootstrap(
                        ds.name.clone(),
                        ds.acceleration.as_ref(),
                        CacheInvalidation::Reload,
                        bootstrap,
                    )
                    .await
                {
                    return Err(RetryError::transient(
                        crate::Error::UnableToInitializeDataConnector {
                            source: "Dataset replacement could not be unloaded".into(),
                        },
                    ));
                }
                *replacement_pending = false;
            }
            match self
                .try_load_dataset_once(
                    Arc::clone(&ds),
                    bootstrap.clone(),
                    Some(Arc::clone(&load_semaphore)),
                )
                .await
            {
                Ok(()) => Ok(()),
                Err(err) if self.status.is_shutdown() => Err(RetryError::permanent(err)),
                Err(err) => {
                    if let Some(message) = waits_for_source.lock().take() {
                        tracing::info!("{message}");
                    }
                    if matches!(err, Error::PermanentDatasetFailure { .. }) {
                        Err(RetryError::permanent(err))
                    } else {
                        Err(RetryError::transient(err))
                    }
                }
            }
        })
        .await;
        let replacement_pending = bootstrap_status.lock().await.1;
        if let Err(err) = outcome
            && gives_up_on_dataset(&err)
            && !self.status.is_shutdown()
            && !(load.retains_registration && replacement_pending)
        {
            self.accelerator_engine_registry
                .dataset_will_not_open(&ds.name)
                .await;
        }
    }

    fn snapshot_bootstrap_task_name(name: &TableReference) -> String {
        format!(
            "snapshot_bootstrap:{}",
            resolve_table_reference(name.clone())
        )
    }

    /// Keeps background bootstrap in the runtime's task registry until it can
    /// register the reader, or its configuration is replaced or removed.
    async fn track_snapshot_bootstrap(
        self: &Arc<Self>,
        name: &TableReference,
        load: Pin<Box<dyn Future<Output = ()> + Send>>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let cancel = self.status.shutdown_token().child_token();
        let task_cancel = cancel.clone();
        let completion = self
            .start_runtime_task(
                &Self::snapshot_bootstrap_task_name(name),
                Some(cancel),
                async move {
                    tokio::select! {
                        biased;
                        () = task_cancel.cancelled() => {},
                        () = load => {},
                    }
                    Ok(())
                },
            )
            .await;
        let name = name.clone();
        Box::pin(async move {
            if let Err(err) = completion.await {
                tracing::error!("Failed to initialize snapshot reader '{name}': {err}");
            }
        })
    }

    async fn cancel_snapshot_bootstrap(&self, name: &TableReference) {
        let task = self
            .tasks
            .write()
            .await
            .remove(&Self::snapshot_bootstrap_task_name(name));
        if let Some(task) = task {
            task.cancel(Duration::from_secs(5)).await;
        }
    }

    /// Bootstraps the accelerator (if any) for a single dataset and loads it
    /// through the normal dataset lifecycle (connector creation,
    /// `AcceleratedTable` construction, `DataFusion` registration, retry with
    /// backoff on transient failure) — identical to how every spicepod-declared
    /// dataset is loaded via [`Runtime::load_dataset`].
    ///
    /// Used for datasets synthesized at runtime (e.g. by catalog-level
    /// acceleration) rather than declared in the Spicepod `datasets:` list.
    // Only the PostgreSQL catalog connector synthesizes datasets today.
    #[cfg(feature = "postgres")]
    pub(crate) async fn load_synthesized_dataset(self: Arc<Self>, ds: Arc<Dataset>) {
        self.synthesized_datasets
            .write()
            .insert(ds.name.clone(), Arc::clone(&ds));
        // Throttle accelerator init to the same `dataset_load_parallelism` budget
        // `load_dataset` enforces. Catalog-level acceleration spawns one
        // `load_synthesized_dataset` task per table (potentially hundreds), and
        // `initialize_datasets_accelerators` does real init work/IO; without a
        // permit here every table would initialize its accelerator at once, ahead
        // of any throttling. The permit is held ONLY around init and dropped before
        // `load_dataset` (which acquires its own permit) -- holding both at once
        // would deadlock once `dataset_load_parallelism` tasks each await a second.
        let bootstrap_status = {
            let Ok(_init_permit) = self.dataset_load_semaphore.acquire().await else {
                unreachable!("Semaphore is never closed.");
            };
            match self
                .initialize_datasets_accelerators(std::slice::from_ref(&ds))
                .await
                .remove(&ds.name)
            {
                Some(Ok(status)) => {
                    self.status
                        .update_dataset(&ds.name, status::ComponentStatus::Initializing);
                    status
                }
                // Error already logged in initialize_datasets_accelerators. The
                // table keeps its error status while its load task retries.
                Some(Err(err)) => match self.retried_initialization(&ds, &err) {
                    Some(bootstrap) => bootstrap,
                    None => return,
                },
                None => {
                    let message = format!(
                        "Dataset {} missing from accelerator initialization results",
                        ds.name
                    );
                    tracing::error!("{message}");
                    self.status.update_dataset(
                        &ds.name,
                        status::ComponentStatus::error_with_message(message),
                    );
                    return;
                }
            }
        };

        let semaphore = Arc::clone(&self.dataset_load_semaphore);
        let load = self.dataset_loads.begin(&ds.name, stored_signal(&ds));
        self.load_dataset(ds, bootstrap_status, semaphore, load)
            .await;
    }

    /// A [`ReconnectingConnector`] for `ds` that builds its real connector — and
    /// registers its component metrics — on first use.
    pub(crate) fn reconnecting_connector(ds: &Arc<Dataset>) -> Arc<dyn DataConnector> {
        let ds_for_build = Arc::clone(ds);
        let build: ConnectorBuilder = Arc::new(move || {
            let ds = Arc::clone(&ds_for_build);
            Box::pin(async move { ds.runtime().build_dataset_connector(Arc::clone(&ds)).await })
        });
        Arc::new(ReconnectingConnector::new(ds.source(), build))
    }

    /// Whether `ds` is served from its existing acceleration as soon as it loads,
    /// connecting to its source in the background: it
    /// [may be](Self::may_serve_existing_acceleration), and its acceleration has a
    /// checkpointed schema to serve.
    pub(crate) async fn serves_existing_acceleration(ds: &Dataset) -> bool {
        Self::may_serve_existing_acceleration(ds) && Self::has_existing_acceleration(ds).await
    }

    /// Whether `ds`'s acceleration has a checkpointed schema to serve from.
    async fn has_existing_acceleration(ds: &Dataset) -> bool {
        Self::existing_acceleration_schema(ds).await.is_some()
    }

    /// Whether `ds`'s configuration allows serving it from an existing acceleration
    /// before its source answers.
    ///
    /// Only datasets whose startup the source does not otherwise shape qualify:
    /// read-only (the write path binds the source when the table is built), not
    /// `changes` (CDC keeps no dataset checkpoint to serve from; see #14611) or
    /// `caching` (which is ready immediately and serves its cache on its own), not
    /// `append` without a `time_column` (which takes the connector's append stream
    /// when the table is built), no embedding or full-text search columns (whose
    /// search indexes wrap the source's provider, so search would fail until the
    /// source answers), no Drasi forwarding (which rides the change stream), not `mode: file_create`, which starts from an empty acceleration by
    /// design, and not the local file connector, which attaches its file watcher
    /// when the table is registered and has no outage to ride out.
    ///
    /// The schema policy must be one the deferred provider reproduces: under
    /// `on_schema_change: block` without recreate-on-mismatch, `FederatedTable::new`
    /// itself defers on the checkpoint schema when the source differs, so resolving
    /// the source later reaches the same outcome as resolving it now; datasets that
    /// recreate or evolve on a schema change need the live schema to decide.
    ///
    /// This runs before the connector exists, so the refresh mode is resolved the way
    /// `DataConnector::resolve_refresh_mode` does by default.
    fn may_serve_existing_acceleration(ds: &Dataset) -> bool {
        ds.acceleration.as_ref().is_some_and(|a| a.enabled)
            && Self::waits_for_source_reason(ds).is_none()
    }

    /// Discards the source commit `ds`'s append refresh last loaded, so its next refresh
    /// starts without a cursor.
    async fn clear_append_cursor(&self, ds: &Dataset) {
        let Some(acceleration) = ds.acceleration.as_ref().filter(|a| a.enabled) else {
            return;
        };
        let refresh_mode = acceleration.refresh_mode.unwrap_or_else(|| {
            runtime_acceleration::acceleration::unset_refresh_mode_for_connector(ds.source())
        });
        if refresh_mode != RefreshMode::Append {
            return;
        }
        let store = crate::dataaccelerator::spice_sys::append_cursor_store_for(
            ds,
            Arc::clone(&self.accelerator_engine_registry),
            runtime_acceleration::sidecar::OpenOption::OpenExisting,
        )
        .await;
        if let Err(e) = store.clear().await {
            tracing::debug!(
                "Dataset '{}' could not clear its append cursor after restoring its acceleration snapshot: {e}",
                ds.name
            );
        }
    }

    /// The configuration that makes an accelerated dataset wait for its source
    /// instead of being served from an existing acceleration (see
    /// [`Self::may_serve_existing_acceleration`]), named the way the user wrote it, or
    /// `None` when it does not wait or is not accelerated.
    fn waits_for_source_reason(ds: &Dataset) -> Option<String> {
        use crate::component::dataset::OnSchemaChange;
        use crate::component::dataset::acceleration::Mode;

        let acceleration = ds.acceleration.as_ref().filter(|a| a.enabled)?;
        // An unset mode resolves the way the connector resolves it (`changes` for
        // `debezium` and `cdc`), which this check runs before the connector exists to ask.
        let refresh_mode = acceleration.refresh_mode.unwrap_or_else(|| {
            runtime_acceleration::acceleration::unset_refresh_mode_for_connector(ds.source())
        });
        let reason = if ds.access().allows_write() {
            "`access: read_write`".to_string()
        } else if ds.has_embeddings() {
            "embedding columns".to_string()
        } else if ds.has_full_text_column() {
            "full-text search columns".to_string()
        } else if ds.drasi.as_ref().is_some_and(is_drasi_forwarding) {
            "Drasi forwarding".to_string()
        } else if acceleration.mode == Mode::FileCreate {
            "`mode: file_create`".to_string()
        } else if ds.source() == crate::dataconnector::file::FILE_DATACONNECTOR {
            "the `file` connector".to_string()
        } else if refresh_mode == RefreshMode::Changes {
            "`refresh_mode: changes`".to_string()
        } else if refresh_mode == RefreshMode::Caching {
            "`refresh_mode: caching`".to_string()
        } else if refresh_mode == RefreshMode::Append && ds.time_column.is_none() {
            "`refresh_mode: append` without a `time_column`".to_string()
        } else if ds.on_schema_change != OnSchemaChange::Block {
            format!("`on_schema_change: {}`", ds.on_schema_change)
        } else if crate::schema_evolution::recreates_on_schema_mismatch(
            acceleration,
            ds.on_schema_change,
            refresh_mode,
        ) {
            format!("`mode: {}`", acceleration.mode)
        } else {
            return None;
        };
        Some(reason)
    }

    /// The reason a file-accelerated dataset that failed to load is not served from
    /// its acceleration, for its status message.
    fn not_served_reason(ds: &Dataset) -> Option<String> {
        // A `sink` or `otlp` dataset reads no source, so it never waits for one: its status
        // gives the cause alone.
        if !ds.is_file_accelerated()
            || runtime_acceleration::acceleration::is_sink_connector(ds.source())
        {
            return None;
        }
        Self::waits_for_source_reason(ds)
    }

    /// Registers `ds` against its existing acceleration without waiting for the
    /// source. The federated side resolves in the background, retrying the source,
    /// while queries are served from the acceleration. The acceleration settings the
    /// source would have inferred are recovered from the checkpoint schema, which
    /// records them, so the dataset registers with the same primary key, indexes and
    /// sort columns it would get from the source. Logs `reason`.
    fn defer_to_existing_acceleration(
        &self,
        ds: &Arc<Dataset>,
        data_connector: &Arc<dyn DataConnector>,
        resolved_refresh_mode: RefreshMode,
        checkpoint_schema: arrow_schema::SchemaRef,
        reason: &SourceUnavailable,
    ) -> (Arc<Dataset>, FederatedTable) {
        let ds = Self::apply_inferred_acceleration(
            Arc::clone(ds),
            &checkpoint_schema,
            resolved_refresh_mode,
        );
        let refresh_source =
            ConnectorRefreshSource::new_arc(Arc::clone(data_connector), Arc::clone(&ds));
        // Snapshot refreshes report snapshot-store failures. The original source
        // remains available for federation without changing the reader's status.
        let refresh_source = if resolved_refresh_mode == RefreshMode::Snapshot {
            refresh_source
        } else {
            crate::dataconnector::refresh_source::ReportingRefreshSource::new_arc(
                refresh_source,
                Arc::clone(&ds),
                Arc::clone(&self.status),
                match reason {
                    SourceUnavailable::Failed {
                        configuration_error,
                        ..
                    } => Some(*configuration_error),
                    SourceUnavailable::NotContacted => None,
                },
            )
        };
        let federated_table = FederatedTable::new_deferred(
            Arc::new(ds.spec.clone()),
            refresh_source,
            checkpoint_schema,
            self.status.shutdown_token(),
        );
        if resolved_refresh_mode != RefreshMode::Snapshot {
            reason.log_serving_from_acceleration(&ds.name);
        }
        (ds, federated_table)
    }

    /// The schema `ds`'s existing acceleration was checkpointed with, when it has one
    /// to serve from.
    /// A checkpoint written before the acceleration's primary key was recorded does
    /// not count: registering without the source could build the accelerator without
    /// a key its table has, so that dataset waits for its source once, and its next
    /// checkpoint records the key.
    async fn existing_acceleration_schema(ds: &Dataset) -> Option<arrow_schema::SchemaRef> {
        // Only a load: a schema recorded for an acceleration no refresh loads is not
        // one, and serving it would hide a dataset whose refresh mode changed.
        let schema = crate::dataconnector::sink::loaded_checkpoint_schema(ds).await?;
        if records_acceleration_primary_key(&schema) {
            return Some(schema);
        }
        tracing::debug!(
            dataset = %ds.name,
            "The acceleration checkpoint for dataset {} does not record its primary key (written by an earlier version), so it waits for its source before serving.",
            ds.name
        );
        None
    }

    /// Whether registration may meet a schema that differs from the
    /// acceleration's, so recreate policies reach `handle_schema_difference`,
    /// which evolves in place, refuses to remove a copy in the shared state
    /// location, or recreates an instance-local table. Deferring instead would
    /// keep a shared dataset loaded rather than report its schema-change refusal.
    fn allows_schema_mismatch(ds: &Dataset, connector: &dyn DataConnector) -> bool {
        ds.acceleration.as_ref().is_some_and(|a| {
            crate::schema_evolution::recreates_on_schema_mismatch(
                a,
                ds.on_schema_change,
                connector.resolve_refresh_mode(a.refresh_mode),
            )
        })
    }

    /// Resolves `ds`'s source provider, or registers `ds` against its existing
    /// acceleration instead: at once for a dataset
    /// [served from its acceleration](Self::serves_existing_acceleration), or when the
    /// source cannot be read and an acceleration exists. Returns the dataset with any
    /// inferred acceleration settings applied.
    async fn federated_table_or_existing_acceleration(
        &self,
        ds: Arc<Dataset>,
        data_connector: &Arc<dyn DataConnector>,
        resolved_refresh_mode: RefreshMode,
        allow_schema_mismatch: bool,
        snapshot_fallback: bool,
    ) -> Result<(Arc<Dataset>, FederatedTable)> {
        // A dataset served from its existing acceleration registers before its real
        // connector is built (see `try_load_dataset_once`); the source is contacted in
        // the background.
        if !snapshot_fallback
            && data_connector
                .as_any()
                .downcast_ref::<ReconnectingConnector>()
                .is_some_and(|connector| !connector.is_connected())
            && let Some(checkpoint_schema) = Self::existing_acceleration_schema(&ds).await
        {
            return Ok(self.defer_to_existing_acceleration(
                &ds,
                data_connector,
                resolved_refresh_mode,
                checkpoint_schema,
                &SourceUnavailable::NotContacted,
            ));
        }

        let read_result = {
            let context = RuntimeConnectorContext::for_dataset(&ds);
            data_connector.read_provider(&context, &ds).await
        };

        match read_result {
            Ok(provider) => {
                // Gap-fill acceleration settings from schema inference (a no-op when
                // the connector emitted no inferred metadata) before the dataset
                // flows into registration and any changes stream.
                let ds = Self::apply_inferred_acceleration(
                    ds,
                    &provider.schema(),
                    resolved_refresh_mode,
                );
                let federated_table = if snapshot_fallback {
                    FederatedTable::new_unchecked(provider)
                } else {
                    FederatedTable::new(
                        Arc::new(ds.spec.clone()),
                        provider,
                        ConnectorRefreshSource::new_arc(
                            Arc::clone(data_connector),
                            Arc::clone(&ds),
                        ),
                        self.status.shutdown_token(),
                        allow_schema_mismatch,
                    )
                    .await
                };
                Ok((ds, federated_table))
            }
            Err(err) => {
                // We couldn't connect to the federated table. If the dataset has an existing
                // accelerated table, we can defer the federated table creation.
                if !snapshot_fallback
                    && let Some(checkpoint_schema) = Self::existing_acceleration_schema(&ds).await
                {
                    return Ok(self.defer_to_existing_acceleration(
                        &ds,
                        data_connector,
                        resolved_refresh_mode,
                        checkpoint_schema,
                        &SourceUnavailable::failed(&err),
                    ));
                }
                let message = load_failure_status(&ds, &err.to_string());
                if err.is_retriable() {
                    self.status.update_dataset(
                        &ds.name,
                        status::ComponentStatus::error_with_message(message),
                    );
                } else {
                    self.refuse_dataset(&ds, message);
                }
                metrics::datasets::LOAD_ERROR.add(1, &[]);
                let spaced_tracer = Arc::clone(&self.spaced_tracer);
                if !err.is_retriable() {
                    error_spaced!(
                        spaced_tracer,
                        key = refusal_log_key(&ds.name, &err.to_string()),
                        "{err}"
                    );
                    return PermanentDatasetFailureSnafu {
                        dataset: ds.name.clone(),
                        reason: err.to_string(),
                    }
                    .fail();
                }
                warn_spaced!(spaced_tracer, key = load_failure_log_key(&ds.name), "{err}");
                UnableToLoadDatasetConnectorSnafu {
                    dataset: ds.name.clone(),
                }
                .fail()
            }
        }
    }

    /// Apply schema inference to a freshly-resolved dataset.
    ///
    /// When the source connector emitted inferred-schema metadata, this fills any
    /// acceleration settings the user left unset (primary key, indexes, sort
    /// columns) and returns a rebuilt `Dataset`. Applying it here — before the
    /// `FederatedTable` and registration are created — ensures every refresh mode,
    /// including CDC (`refresh_mode: changes`), observes the inferred values.
    /// `resolved_refresh_mode` (the connector-resolved mode, not the raw Spicepod
    /// value) gates which inferred settings are safe to apply — see
    /// `apply_inferred_schema`. Schema inference is always attempted; this returns
    /// `ds` unchanged when the dataset is not accelerated or the source emitted no
    /// usable metadata.
    ///
    /// `source_schema` is the source provider's schema, or — when the dataset is
    /// served from an existing acceleration before the source answers — the
    /// acceleration checkpoint's schema, which preserves the inferred metadata
    /// recorded when the acceleration was built.
    fn apply_inferred_acceleration(
        ds: Arc<Dataset>,
        source_schema: &arrow_schema::SchemaRef,
        resolved_refresh_mode: RefreshMode,
    ) -> Arc<Dataset> {
        use crate::component::dataset::schema_inference::apply_inferred_schema;
        use data_components::inferred_schema::InferredSchema;

        // Skip when the dataset is not accelerated — including an `acceleration`
        // block that is present but `enabled: false`, which the rest of the runtime
        // treats as non-accelerated. Schema inference is always attempted, so a
        // source that exposed no inferred metadata simply yields an empty set below.
        if !ds.acceleration.as_ref().is_some_and(|a| a.enabled) {
            return ds;
        }

        let inferred = InferredSchema::from_metadata(source_schema.metadata());
        // Only acceleration settings (primary key / indexes / sort / shard key) are
        // applied here; inferred sizing and column statistics ride on the provider
        // schema metadata and are surfaced as table statistics / tuning inputs
        // elsewhere. Skip the refresh_sql parse and dataset rebuild when nothing
        // acceleration-relevant was inferred (e.g. sizing only).
        // `shard_key` is consumed by Cayenne (see `apply_inferred_shard_key`), so it
        // matters only for an accelerated dataset.
        let shard_key_relevant = !inferred.shard_key.is_empty() && ds.acceleration.is_some();
        if inferred.primary_key.is_empty()
            && inferred.indexes.is_empty()
            && inferred.sort_columns.is_empty()
            && !shard_key_relevant
        {
            return ds;
        }

        // Resolve the schema the accelerator will actually store. When a refresh_sql
        // reshapes the schema, validate inferred columns against the projected
        // schema; if it can't be parsed, skip inference rather than risk injecting a
        // column the accelerator would later reject.
        let effective_schema = match ds
            .acceleration
            .as_ref()
            .and_then(|a| a.refresh_sql.as_ref())
        {
            Some(sql) => match crate::datafusion::refresh_sql::parse_refresh_sql(
                ds.name.clone(),
                sql.as_str(),
                Arc::clone(source_schema),
            ) {
                Ok((_, projected)) => projected,
                Err(error) => {
                    tracing::debug!(
                        dataset = %ds.name,
                        %error,
                        "Skipping schema inference; could not parse refresh_sql to validate inferred columns"
                    );
                    return ds;
                }
            },
            None => Arc::clone(source_schema),
        };

        let mut new_ds = (*ds).clone();
        if let Some(acceleration) = new_ds.acceleration.as_mut() {
            apply_inferred_schema(
                acceleration,
                &inferred,
                &effective_schema,
                ds.name.table(),
                resolved_refresh_mode,
            );
        }
        Arc::new(new_ds)
    }

    pub(crate) async fn register_loaded_dataset(
        self: Arc<Self>,
        mut ds: Arc<Dataset>,
        data_connector: Arc<dyn DataConnector>,
        accelerated_table: Option<crate::datafusion::PreparedAcceleratedTable>,
        bootstrap_status: AcceleratorBootstrap,
        load_semaphore: Option<Arc<Semaphore>>,
    ) -> Result<()> {
        // Owned (not borrowed from `ds`) so the dataset can be rebuilt below by
        // schema inference without holding a borrow across the reassignment.
        let source = ds.source().to_string();
        let claim = bootstrap_status.clone();
        let snapshot_fallback = bootstrap_status.is_pending();
        let replaces_snapshot_reader =
            bootstrap_status.is_bootstrapped() && self.df.table_exists(&ds.name);
        let spaced_tracer = Arc::clone(&self.spaced_tracer);
        if let Some(acceleration) = &ds.acceleration
            && data_connector.resolve_refresh_mode(acceleration.refresh_mode)
                == RefreshMode::Changes
            && !data_connector.supports_changes_stream()
        {
            let err = AcceleratedTableInvalidChangesSnafu {
                dataset_name: ds.name.to_string(),
            }
            .build();
            warn_spaced!(spaced_tracer, key = load_failure_log_key(&ds.name), "{err}");
            return Err(err);
        }

        let mut overlap_warning = None;
        if let Some(acceleration) = ds.acceleration.as_ref().filter(|a| a.enabled) {
            let refresh_mode = data_connector.resolve_refresh_mode(acceleration.refresh_mode);
            let dataset_name = ds.name.to_string();
            let rule = cayenne_key_rule(&ds, acceleration, refresh_mode);
            if let (Some(rule), Some(key)) = (rule, acceleration.primary_key.as_ref()) {
                tracing::info!("{}", key_rule_line(&dataset_name, key, rule));
            }
            if !acceleration.on_conflict.is_empty() {
                tracing::warn!(
                    "{}",
                    cayenne_on_conflict_warning(&dataset_name, acceleration, rule)
                );
            }
            if let Some(KeyRule::NewestByTime(time_column)) = rule
                && refresh_mode == RefreshMode::Append
                && acceleration.refresh_append_overlap.is_none()
            {
                overlap_warning = Some(newest_by_time_without_overlap_warning(
                    &dataset_name,
                    time_column,
                ));
            }
        }

        // A `drasi` block only takes effect through the change stream, so a
        // dataset without one forwards nothing. Silently publishing no changes
        // to a configured Drasi source is worse than refusing the dataset: the
        // continuous queries downstream would simply never fire, with nothing to
        // point at.
        if ds.drasi.as_ref().is_some_and(is_drasi_forwarding) {
            let refresh_mode = ds
                .acceleration
                .as_ref()
                .map(|a| data_connector.resolve_refresh_mode(a.refresh_mode));

            let reason = match refresh_mode {
                None => Some("not accelerated".to_string()),
                // Lowercased to match the value as it is spelled in the
                // Spicepod, which is what the operator has to change.
                Some(mode) if mode != RefreshMode::Changes => Some(format!(
                    "accelerated with 'refresh_mode: {}'",
                    format!("{mode:?}").to_lowercase()
                )),
                Some(_) if !data_connector.supports_changes_stream() => Some(format!(
                    "backed by the {source} connector, which does not support change data capture"
                )),
                Some(_) => None,
            };

            if let Some(reason) = reason {
                let err = DrasiWithoutChangeStreamSnafu {
                    dataset_name: ds.name.to_string(),
                    reason,
                }
                .build();
                warn_spaced!(spaced_tracer, key = load_failure_log_key(&ds.name), "{err}");
                return Err(err);
            }
        }

        // Durable write-back delivers each committed row to the source. Unless
        // the connector can do that atomically, delivery has to emulate an
        // upsert as a standalone delete plus a separate insert — and because the
        // accelerator is CDC-fed from that same source, the delete echoes back
        // and erases the committed row. A failure between the two legs then
        // leaves the write gone from both sides with nothing reported. Refuse
        // the dataset instead of accepting a config that can lose data.
        if let Some(acceleration) = &ds.acceleration
            && acceleration.enabled
            && acceleration.resolves_to_durable_write_back()
            && !data_connector.supports_durable_write_back_delivery()
        {
            // `supports_durable_write_back_delivery` is a synchronous capability
            // flag, so this answer is the same on every attempt: refuse
            // permanently rather than rebuilding the connector forever.
            let err = DurableWriteBackUnsupportedBySourceSnafu {
                dataset_name: ds.name.to_string(),
                connector: source.clone(),
            }
            .build();
            return Err(refuse_permanently(&ds, &self.status, &spaced_tracer, &err));
        }

        let allow_schema_mismatch = Self::allows_schema_mismatch(&ds, &*data_connector);

        // Test dataset connectivity by attempting to get a read provider.
        // Acquire the load semaphore (if provided) to limit concurrent source queries.
        let load_guard = if let Some(sem) = &load_semaphore {
            let Ok(guard) = sem.acquire().await else {
                unreachable!("Semaphore is never closed.");
            };
            Some(guard)
        } else {
            None
        };
        let schema_start = Instant::now();
        let resolved_refresh_mode = data_connector
            .resolve_refresh_mode(ds.acceleration.as_ref().and_then(|a| a.refresh_mode));

        let read_from = if reads_its_parents_table(&ds) {
            let parent = TableReference::parse_str(ds.path());
            let instance = self.df.capture_table_instance(&parent).await;
            Some((parent, instance))
        } else {
            None
        };
        let (resolved_ds, federated_table) = self
            .federated_table_or_existing_acceleration(
                Arc::clone(&ds),
                &data_connector,
                resolved_refresh_mode,
                allow_schema_mismatch,
                snapshot_fallback,
            )
            .await?;
        ds = resolved_ds;
        // What revoked it reports the dataset's status.
        if claim.is_revoked_claim() {
            return Err(Error::UnableToCreateAcceleratedTable {
                dataset: ds.name.clone(),
                source: Box::new(crate::datafusion::Error::DatasetChanged {
                    dataset_name: ds.name.to_string(),
                }),
            });
        }

        let records_commits = federated_table
            .try_table_provider_sync_ref()
            .is_some_and(|provider| incremental_append_source(provider.as_ref()).is_some());
        // A source that records its commits (Iceberg) needs no overlap.
        if !records_commits && let Some(warning) = overlap_warning {
            tracing::warn!("{warning}");
        }

        tracing::debug!(dataset = %ds.name, duration_ms = schema_start.elapsed().as_millis(), "Dataset schema inference complete");

        // Release the load permit before registration so other datasets can
        // begin their source-facing work while this one registers.
        drop(load_guard);

        // `on_schema_change: fail` records an actionable message when a schema change
        // deferred the provider. Capture it now (the table is moved into registration)
        // and surface it as the dataset status AFTER registration completes —
        // registration marks checkpointed datasets Ready, which the fail policy
        // must override. The deferred retry keeps serving the existing acceleration
        // and self-heals (a later refresh restores Ready) if the source reverts.
        let schema_change_failure = federated_table.schema_change_failure().map(str::to_string);

        let register_start = Instant::now();
        match Arc::clone(&self)
            .register_dataset(
                Arc::clone(&ds),
                RegisterDatasetContext {
                    data_connector: Arc::clone(&data_connector),
                    federated_read_table: federated_table,
                    source,
                    accelerated_table,
                    bootstrap_status,
                },
            )
            .await
        {
            Ok(()) => {
                tracing::info!(
                    duration_ms = register_start.elapsed().as_millis(),
                    "{}",
                    dataset_registered_trace(
                        data_connector.as_ref(),
                        &ds,
                        self.df.results_cache_provider().is_some()
                    )
                );
                self.monitor_availability(&ds, data_connector.as_ref())
                    .await;
                // The move of the parent's readers may have run before this one
                // was registered.
                if let Some((parent, instance)) = read_from
                    && !(instance.was_registered()
                        && self.df.table_instance_is_current(&instance).await)
                {
                    let runtime = Arc::clone(&self);
                    tokio::spawn(async move { runtime.move_passthroughs_of(&parent).await });
                }
                let engine = ds.acceleration.as_ref().map_or_else(
                    || "None".to_string(),
                    |acc| {
                        if acc.enabled {
                            acc.engine.to_string()
                        } else {
                            "None".to_string()
                        }
                    },
                );
                if !replaces_snapshot_reader {
                    metrics::datasets::COUNT.add(1, &[KeyValue::new("engine", engine)]);
                }
                seed_superseded_rows(&ds, data_connector.as_ref());

                if let Some(message) = schema_change_failure {
                    self.status.update_dataset(
                        &ds.name,
                        status::ComponentStatus::error_with_message(message),
                    );
                }

                Ok(())
            }
            Err(err) if claim.is_revoked_claim() => Err(err),
            Err(err) => {
                let permanent = is_permanent_dataset_failure(&err);
                if permanent {
                    self.refuse_dataset(&ds, err.to_string());
                } else {
                    self.status.update_dataset(
                        &ds.name,
                        status::ComponentStatus::error_with_message(err.to_string()),
                    );
                }
                metrics::datasets::LOAD_ERROR.add(1, &[]);
                if permanent {
                    error_spaced!(
                        spaced_tracer,
                        key = refusal_log_key(&ds.name, &err.to_string()),
                        "{err}"
                    );
                    return PermanentDatasetFailureSnafu {
                        dataset: ds.name.clone(),
                        reason: err.to_string(),
                    }
                    .fail();
                }
                warn_spaced!(spaced_tracer, key = load_failure_log_key(&ds.name), "{err}");

                Err(err)
            }
        }
    }

    /// Unregisters `ds_name` and discards what is cached over it.
    ///
    /// `cause` is the caller's intent, which this cannot infer: most callers
    /// unregister the dataset only to register a replacement, and telling the
    /// results cache those were unloads would deny them the stale-serving window
    /// their reload is exactly what revalidates.
    async fn remove_dataset(
        self: Arc<Self>,
        ds_name: TableReference,
        ds_acceleration: Option<&Acceleration>,
        cause: CacheInvalidation,
    ) -> bool {
        self.remove_dataset_with_bootstrap(
            ds_name,
            ds_acceleration,
            cause,
            &BootstrapStatus::None.into(),
        )
        .await
    }

    async fn remove_dataset_with_bootstrap(
        self: Arc<Self>,
        ds_name: TableReference,
        ds_acceleration: Option<&Acceleration>,
        cause: CacheInvalidation,
        bootstrap: &AcceleratorBootstrap,
    ) -> bool {
        let was_registered = self.df.table_exists(&ds_name);
        if was_registered && let Some(datasets_health_monitor) = &self.datasets_health_monitor {
            datasets_health_monitor
                .deregister_dataset(&ds_name.to_string())
                .await;
        }
        // Pending construction also owns storage without a catalog entry.
        if let Err(e) = self
            .df
            .remove_table_with_bootstrap(&ds_name, bootstrap)
            .await
        {
            // What revoked it unloads or replaces the dataset.
            if bootstrap.is_revoked_claim() {
                return false;
            }
            tracing::warn!("Unable to unload dataset {}: {}", &ds_name, e);
            return false;
        }

        // Drop the dataset's CDC schema-evolution settings; a reload re-installs
        // them at registration before the changes stream starts.
        crate::accelerated::refresh_task::changes::remove_cdc_schema_evolution(&ds_name);
        self.status.remove_dataset_freshness(&ds_name);

        // Deregistering the table is not enough to stop it being read: a cached
        // logical plan holds the `TableSource` it was planned against, so a query
        // executed before this point keeps executing against the retired provider,
        // answering rows from a dataset the catalog no longer lists (#14251). A
        // cached result reads the same way. Both discards happen *here*, after the
        // deregistration, rather than in the callers that used to do them before it:
        // a query planning in the window between a caller's discard and the
        // deregistration would otherwise cache a plan over the provider being retired.
        //
        // The plan discard is deliberately the blanket one, as `update_dataset` and
        // `remove_view` both use. `invalidate_for_table` would reach this dataset's own
        // plans, but a dataset leaves the app at human timescale and the cost of being
        // wrong about which plans reach it is the defect above, so the price paid is a
        // replan of everything else.
        self.df.clear_cached_plans().await;
        self.invalidate_cached_results_because(&ds_name, cause)
            .await;

        tracing::info!("Unloaded dataset {}", &ds_name);
        let engine = ds_acceleration.map_or_else(
            || "None".to_string(),
            |acc| {
                if acc.enabled {
                    acc.engine.to_string()
                } else {
                    "None".to_string()
                }
            },
        );

        if ds_acceleration.is_some()
            && let Err(e) = Arc::clone(&self)
                .remove_dataset_or_view_schedule(&ds_name)
                .await
        {
            tracing::warn!("Unable to remove dataset schedule for {}: {e}", &ds_name);
        }

        if was_registered {
            metrics::datasets::COUNT.add(-1, &[KeyValue::new("engine", engine)]);
        }
        true
    }

    /// Reload each dataset named on `changes`, whose shared acceleration
    /// changed writer: a takeover reopens it from what the previous writer
    /// committed and starts its refresh, a handover stops its refresh.
    ///
    /// Holds the runtime only while it handles a change. The senders of
    /// `changes` belong to the runtime's own `DataFusion`, so a strong
    /// reference held across `recv` would keep the runtime, and every
    /// acceleration and metastore connection it opened, alive after it shuts
    /// down: a runtime started again in the same process would then share the
    /// stopped one's metastore connections to files since replaced.
    pub(crate) async fn reload_on_writer_changes(
        runtime: std::sync::Weak<Self>,
        mut changes: tokio::sync::mpsc::UnboundedReceiver<crate::datafusion::WriterRoleChange>,
    ) {
        use crate::datafusion::WriterRoleChange;

        let mut queued = VecDeque::new();
        // Building a replacement first stops the tasks of the table it
        // replaces, the watch that asks for the reload among them, so a reload
        // that leaves that table registered is tried again from here.
        let mut kept = KeptTables::new();
        loop {
            let (change, retried) = if let Some(change) = queued.pop_front() {
                (change, None)
            } else {
                tokio::select! {
                    change = changes.recv() => match change {
                        Some(change) => (change, None),
                        None => return,
                    },
                    (name, retried) = next_kept_table(&mut kept) => {
                        (WriterRoleChange::Dataset(name), Some(retried))
                    }
                }
            };
            // Dropped at the end of this iteration, before the next `recv`.
            let Some(this) = runtime.upgrade() else {
                return;
            };
            // A shutdown hands writing over first; the datasets it stops are
            // not reloaded on the way out.
            if this.status.is_shutdown() {
                return;
            }
            let (name, cause, asked_by) = match change {
                WriterRoleChange::Dataset(name) => (name, ReloadCause::WriterChanged, None),
                // The reload already due for the dataset reads its source too.
                WriterRoleChange::SourceRecovered(name, _) if kept.contains_key(&name) => continue,
                WriterRoleChange::SourceRecovered(name, instance) => {
                    (name, ReloadCause::SourceRecovered, Some(instance))
                }
                WriterRoleChange::View(name, instance) => {
                    if let Some(instance) = instance.get().cloned() {
                        tokio::spawn(async move {
                            this.reload_view_on_writer_change(&name, &instance).await;
                        });
                    } else {
                        tracing::debug!(
                            "Skipping writer-change reload for accelerated view '{name}' because the table has not finished opening."
                        );
                    }
                    continue;
                }
            };
            let asked_again = retried.is_none();
            let mut unloaded = None;
            if let Some(earlier) = retried.or_else(|| kept.remove(&name)) {
                let unregistered =
                    !this.df.table_exists(&name) && !this.df.awaits_first_use(&name).await;
                if unregistered || this.still_serves(&name, earlier.served.as_ref()).await {
                    unloaded = earlier.unloaded;
                } else if !asked_again {
                    // A Spicepod change replaced the table meanwhile.
                    continue;
                }
            }
            let recovered = cause == ReloadCause::SourceRecovered;
            let served = if let Some(instance) = asked_by {
                // The table that asked was replaced, by one that asks for itself if it has to.
                if !this.df.table_instance_is_current(&instance).await
                    || !this.full_text_awaits_source(&name).await
                {
                    continue;
                }
                Some(instance)
            } else if this.df.table_exists(&name) {
                Some(this.df.capture_table_instance(&name).await)
            } else {
                None
            };
            // One installed from here on counts as a change since.
            let replacements = this.dataset_loads.replacements(&name);
            let Some(app) = this.read_app().await else {
                continue;
            };
            // Read last: a Spicepod change marks the dataset before it touches
            // the table, and installs its app before it clears the mark.
            if this.dataset_loads.is_changing(&name) || !this.is_installed(&app).await {
                if recovered {
                    continue;
                }
                let unloaded = unloaded.unwrap_or(Unloaded {
                    replacements,
                    recreate: false,
                });
                let again = Kept::after(SPICEPOD_CHANGE_RETRY, served, Some(unloaded));
                kept.insert(name, again);
                continue;
            }
            // The changes `app` already has are no longer to come.
            let replacements = this.dataset_loads.replacements(&name);
            let Some(dataset) = this.definition_to_load(&app, &name) else {
                continue;
            };
            // A load that is retrying registers the dataset itself.
            if served.is_none() && this.dataset_loads.is_active(&name) {
                let again = Kept::after(WRITER_ROLE_RELOAD_RETRY, None, unloaded);
                kept.insert(name, again);
                continue;
            }
            // A reload left nothing registered and nothing loading it, so it is loaded as
            // an added one is. One that awaits its first use is loaded: initializing it
            // could delete what a first write stores meanwhile.
            if served.is_none()
                && !this.df.awaits_first_use(&name).await
                && let Some(unloaded) = unloaded
            {
                // An installed change may have replaced the stored acceleration, which is
                // then initialized again. Otherwise that could only delete the stored rows
                // of a `mode: file_create`.
                let initialize = unloaded.replacements != replacements
                    || unloaded.recreate
                    || this
                        .recreate_awaits_writer_and_writes(dataset.as_ref())
                        .await
                        .is_some();
                let bootstrap = if initialize {
                    this.df.awaiting_accelerator_reinitialization(&name)
                } else {
                    BootstrapStatus::None.into()
                };
                if this
                    .load_again_if_unchanged(&dataset, None, LoadAgain::Over(bootstrap))
                    .await
                    == LoadedAgain::PutOff
                {
                    let again = Kept::after(WRITER_ROLE_RELOAD_RETRY, None, Some(unloaded));
                    kept.insert(name, again);
                }
                continue;
            }
            if !dataset.is_accelerated() {
                continue;
            }
            let role = this.writer_role(dataset.as_ref()).await;
            // A dataset the reload could not reopen is loaded again as an added
            // one is, retrying, rather than wait for another change of writer
            // that may never come.
            let loaded = match Arc::clone(&this)
                .update_dataset_with_reload(
                    Arc::clone(&dataset),
                    BootstrapStatus::None.into(),
                    cause,
                    served.as_ref(),
                )
                .await
            {
                // Before the requests below are dropped as answered: nothing was reloaded.
                Some(LoadAgain::Abandoned) => continue,
                Some(load_again) => {
                    this.load_again_if_unchanged(&dataset, served.as_ref(), load_again)
                        .await
                }
                None if this.still_serves(&name, served.as_ref()).await
                    || !this.df.table_exists(&name) =>
                {
                    LoadedAgain::PutOff
                }
                None => LoadedAgain::Done,
            };
            match loaded {
                LoadedAgain::Done => {
                    let runtime = Arc::clone(&this);
                    let installed = dataset.name.clone();
                    tokio::spawn(async move { runtime.move_passthroughs_of(&installed).await });
                }
                LoadedAgain::Loading => {}
                LoadedAgain::PutOff | LoadedAgain::Unloaded { .. } => {
                    let served = if this.still_serves(&name, served.as_ref()).await {
                        served
                    } else {
                        None
                    };
                    let (delay, recreate) = match loaded {
                        LoadedAgain::Unloaded { recreate } => (SPICEPOD_CHANGE_RETRY, recreate),
                        _ => (WRITER_ROLE_RELOAD_RETRY, false),
                    };
                    let unloaded = Unloaded {
                        replacements,
                        recreate,
                    };
                    let again = Kept::after(delay, served, Some(unloaded));
                    let role = role.clone();
                    kept.insert(name.clone(), Kept { role, ..again });
                }
            }
            // Installing a takeover table precedes replay. A busy log can
            // therefore leave a new table in place while the usual retry
            // still names the old one. Follow the installed identity only
            // while the same definition is wanted. A concurrent edit, removal
            // or independent load owns its own retry.
            if !matches!(loaded, LoadedAgain::Loading)
                && this.status.dataset_recovery_pending(&name)
                && this.df.table_exists(&name)
                && this.dataset_loads.replacements(&name) == replacements
            {
                let current = this.df.capture_table_instance(&name).await;
                if this.still_wanted(&dataset, Some(&current)).await
                    && this.status.dataset_recovery_pending(&name)
                {
                    kept.insert(
                        name.clone(),
                        Kept::after(crate::otlp_staging::LOG_RECHECK, Some(current), None),
                    );
                }
            }
            // Requests for this dataset that arrived during its reload were
            // made by the table it replaced (a table still serving the wrong
            // role asks again), so they are answered; a table that still
            // serves the wrong role asks again later. One opened just before
            // this instance became the writer has asked already.
            while let Ok(next) = changes.try_recv() {
                let answered = match &next {
                    WriterRoleChange::Dataset(dataset) => {
                        (*dataset == name
                            && !(loaded == LoadedAgain::Done
                                && this.opened_before_writing(&name, role.as_ref()).await))
                            || queued.iter().any(|change| {
                                matches!(change, WriterRoleChange::Dataset(queued) if queued == dataset)
                            })
                    }
                    WriterRoleChange::SourceRecovered(dataset, _) => {
                        *dataset == name
                            || queued.iter().any(|change| {
                                matches!(change, WriterRoleChange::SourceRecovered(queued, _) if queued == dataset)
                            })
                    }
                    WriterRoleChange::View(..) => false,
                };
                if answered {
                    continue;
                }
                queued.push_back(next);
            }
        }
    }

    /// Loads `ds` after a change of writer could not reopen it, unless a Spicepod
    /// change made meanwhile removed it, defined it otherwise, or loaded it itself
    /// (#18466). `served` is the table registered when the reload began.
    ///
    /// Returns once the first attempt of a full reload has ended, so that what reads
    /// the dataset is reopened after it. Further attempts run on.
    async fn load_again_if_unchanged(
        self: &Arc<Self>,
        ds: &Arc<Dataset>,
        served: Option<&TableInstance>,
        load_again: LoadAgain,
    ) -> LoadedAgain {
        let (bootstrap, load) = match load_again {
            // Nothing was changed, so there is nothing to load or to try again.
            LoadAgain::Abandoned => return LoadedAgain::Done,
            LoadAgain::Over(bootstrap) => {
                if !self.may_load_again(ds, served).await {
                    return LoadedAgain::PutOff;
                }
                let load = self.dataset_loads.begin(&ds.name, stored_signal(ds));
                // For a change that looked for loads to supersede before this one began.
                // A later one supersedes it.
                if !self.still_wanted(ds, served).await {
                    return LoadedAgain::PutOff;
                }
                if served.is_none() {
                    self.status
                        .update_dataset(&ds.name, status::ComponentStatus::Initializing);
                }
                (bootstrap, load)
            }
            LoadAgain::Anew {
                connector,
                recreate,
            } => {
                let claim = match self
                    .df
                    .claim_for_reload(&ds.name, || self.may_load_again(ds, served))
                    .await
                {
                    Ok(Some(claim)) => claim,
                    Ok(None) => return LoadedAgain::PutOff,
                    Err(source) => {
                        let err = Error::UnableToCreateAcceleratedTable {
                            dataset: ds.name.clone(),
                            source: Box::new(source),
                        };
                        let queries = self.queries_until_reopen(&ds.name).await;
                        tracing::warn!("{}", dataset_reopen_warning(&ds.name, queries, &err));
                        return LoadedAgain::PutOff;
                    }
                };
                self.status
                    .update_dataset(&ds.name, status::ComponentStatus::Refreshing);
                let failed = self
                    .full_reload(
                        ds,
                        connector,
                        claim.clone(),
                        ReloadCause::WriterChanged,
                        recreate,
                    )
                    .await;
                let unloaded = LoadedAgain::Unloaded {
                    recreate: recreate && !claim.was_initialized(),
                };
                let Some(bootstrap) = failed else {
                    return if claim.is_revoked() {
                        unloaded
                    } else if served.is_some() && self.still_serves(&ds.name, served).await {
                        LoadedAgain::PutOff
                    } else {
                        LoadedAgain::Done
                    };
                };
                let load = self.dataset_loads.begin(&ds.name, stored_signal(ds));
                // While the claim holds, no change has taken the dataset. A later one
                // supersedes the load.
                if self.dataset_loads.is_changing(&ds.name) || claim.is_revoked() {
                    return unloaded;
                }
                // The claim would have the retries recreate the acceleration.
                let bootstrap = if recreate {
                    bootstrap
                } else {
                    BootstrapStatus::None.into()
                };
                (bootstrap, load)
            }
        };
        let load_semaphore = Arc::clone(&self.dataset_load_semaphore);
        let (runtime, ds) = (Arc::clone(self), Arc::clone(ds));
        tokio::spawn(async move {
            Arc::clone(&runtime)
                .load_dataset(Arc::clone(&ds), bootstrap, load_semaphore, load)
                .await;
            runtime.move_passthroughs_of(&ds.name).await;
        });
        LoadedAgain::Loading
    }

    /// Whether `ds` is [`Self::still_wanted`] and nothing else is loading it.
    async fn may_load_again(
        self: &Arc<Self>,
        ds: &Arc<Dataset>,
        served: Option<&TableInstance>,
    ) -> bool {
        !self.dataset_loads.is_active(&ds.name) && self.still_wanted(ds, served).await
    }

    /// Whether `ds` is still the definition to load over `served`: no Spicepod change
    /// has replaced it or is about to.
    async fn still_wanted(
        self: &Arc<Self>,
        ds: &Arc<Dataset>,
        served: Option<&TableInstance>,
    ) -> bool {
        // First: a change installs its app before it clears its mark.
        if self.dataset_loads.is_changing(&ds.name) {
            return false;
        }
        let Some(app) = self.read_app().await else {
            return false;
        };
        self.definition_to_load(&app, &ds.name)
            .is_some_and(|wanted| wanted == *ds)
            && self.still_serves(&ds.name, served).await
    }

    /// The definition of `name` to load under the installed `app`: the one that stands
    /// ([`DatasetLoads::stands`]) if `app` has one that was refused. `None` if `app` does
    /// not define the dataset.
    fn definition_to_load(
        self: &Arc<Self>,
        app: &Arc<App>,
        name: &TableReference,
    ) -> Option<Arc<Dataset>> {
        let standing = self.dataset_loads.standing(name);
        self.declared_dataset(standing.as_ref().unwrap_or(app), name)
    }

    /// Each dataset the installed `app` names, as [`Self::definition_to_load`] has it.
    fn definitions_in_force(self: &Arc<Self>, app: &Arc<App>) -> Vec<Arc<Dataset>> {
        let mut datasets = Arc::clone(self).get_valid_datasets(app, LogErrors(false));
        datasets.retain(|ds| self.dataset_loads.standing(&ds.name).is_none());
        // Not from the valid ones: a definition can be refused for being invalid.
        let mut standing: Vec<(Arc<App>, HashSet<TableReference>)> = Vec::new();
        for ds in &app.datasets {
            let Ok(name) = Dataset::parse_table_reference(&ds.name) else {
                continue;
            };
            let Some(app) = self.dataset_loads.standing(&name) else {
                continue;
            };
            if let Some((_, names)) = standing.iter_mut().find(|(of, _)| Arc::ptr_eq(of, &app)) {
                names.insert(name);
            } else {
                standing.push((app, HashSet::from([name])));
            }
        }
        for (app, names) in standing {
            let mut stand = Arc::clone(self).get_valid_datasets(&app, LogErrors(false));
            stand.retain(|ds| names.contains(&ds.name));
            datasets.append(&mut stand);
        }
        datasets
    }

    async fn is_installed(&self, app: &Arc<App>) -> bool {
        self.read_app()
            .await
            .is_some_and(|installed| Arc::ptr_eq(&installed, app))
    }

    /// The dataset `name` as `app` defines it. A catalog's tables are
    /// synthesized, not declared in the Spicepod.
    fn declared_dataset(
        self: &Arc<Self>,
        app: &Arc<App>,
        name: &TableReference,
    ) -> Option<Arc<Dataset>> {
        Arc::clone(self)
            .get_valid_datasets(app, LogErrors(false))
            .into_iter()
            .find(|ds| ds.name == *name)
            .or_else(|| self.synthesized_datasets.read().get(name).cloned())
    }

    /// Whether `served`, the table registered for `name` when a reload began, still is.
    async fn still_serves(&self, name: &TableReference, served: Option<&TableInstance>) -> bool {
        match served {
            Some(served) => self.df.table_instance_is_current(served).await,
            None => !self.df.table_exists(name),
        }
    }

    /// Move the datasets that read `parent`'s table through `localpod`, with no
    /// acceleration of their own ([`reads_its_parents_table`]), to the table
    /// registered for it now: each holds the one it was registered with. One that
    /// cannot be moved keeps that table, which serves what its replacement commits.
    ///
    /// Holds the apply lock, so each is moved as the definition in force has it
    /// ([`Self::definitions_in_force`]). One that is loading asks for this again if
    /// it registers a table that was replaced meanwhile, and one that awaits its
    /// first query reads the parent then.
    async fn move_passthroughs_of(self: Arc<Self>, parent: &TableReference) {
        let _serialize = self.apply_app_lock.lock().await;
        if self.status.is_shutdown() {
            return;
        }
        let Some(app) = self.read_app().await else {
            return;
        };
        let mut unmoved = self.definitions_in_force(&app);
        unmoved.retain(|ds| reads_its_parents_table(ds));
        let mut parents = VecDeque::from([resolve_table_reference(parent.clone())]);
        while let Some(parent) = parents.pop_front() {
            let (children, others) = unmoved
                .into_iter()
                .partition(|ds| localpod_parent(ds).as_ref() == Some(&parent));
            unmoved = others;
            for ds in children {
                while self.df.serves_loaded_dataset(&ds.name).await
                    && !self.move_passthrough(&ds, &parent).await
                {}
                parents.push_back(resolve_table_reference(ds.name.clone()));
            }
        }
    }

    /// Returns `false` if the dataset was registered again meanwhile, perhaps over
    /// an earlier table of its parent.
    async fn move_passthrough(&self, ds: &Arc<Dataset>, parent: &ResolvedTableReference) -> bool {
        let moved = async {
            let registered = self.df.capture_table_instance(&ds.name).await;
            let connector = self.get_dataconnector_from_dataset(Arc::clone(ds)).await?;
            let provider = connector
                .read_provider(&RuntimeConnectorContext::for_dataset(ds), ds)
                .await
                .boxed()
                .context(UnableToInitializeDataConnectorSnafu)?;
            let moved = self
                .df
                .replace_federated_table(&registered, ds, &connector, provider)
                .await
                .context(UnableToAttachDataConnectorSnafu {
                    data_connector: ds.source(),
                    connector_component: ConnectorComponent::from(ds.as_ref()),
                })?;
            Ok::<_, Error>(moved.then_some(connector))
        }
        .await;
        match moved {
            Ok(Some(connector)) => {
                tracing::debug!(
                    "Dataset {} reads the table that replaced the one of its parent {parent}",
                    ds.name
                );
                self.df.clear_cached_plans().await;
                self.invalidate_cached_results_for(&ds.name).await;
                self.monitor_availability(ds, connector.as_ref()).await;
            }
            Ok(None) => return false,
            Err(error) => tracing::debug!(
                "Dataset {} keeps reading the table its parent {parent} replaced: {error}",
                ds.name
            ),
        }
        true
    }

    /// Check the availability of the table registered for `ds` from now on, if it
    /// asks for that.
    async fn monitor_availability(&self, ds: &Dataset, connector: &dyn DataConnector) {
        if connector
            .initialization_for_dataset(ds)
            .is_dataset_health_monitor_enabled()
            && let Some(datasets_health_monitor) = &self.datasets_health_monitor
            && let Err(err) = datasets_health_monitor.register_dataset(ds).await
        {
            tracing::warn!(
                "Unable to add dataset {} for availability monitoring: {err}",
                &ds.name
            );
        }
    }

    async fn update_dataset_with_bootstrap(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        bootstrap: AcceleratorBootstrap,
    ) -> Option<AcceleratorBootstrap> {
        self.update_dataset_with_reload(ds, bootstrap, ReloadCause::Configuration, None)
            .await
            .map(|load_again| match load_again {
                LoadAgain::Over(bootstrap) => bootstrap,
                LoadAgain::Anew { .. } | LoadAgain::Abandoned => BootstrapStatus::None.into(),
            })
    }

    /// Who writes the acceleration of `source`, when instances share it. Changes
    /// from now on are new to the returned role.
    async fn writer_role(
        &self,
        source: &dyn AccelerationSource,
    ) -> Option<data_accelerator_api::WriterRole> {
        let mut role = self
            .df
            .accelerator_engine_registry()
            .get_accelerator_engine(source.acceleration()?.engine)
            .await?
            .writer_role(source)
            .await?;
        role.writes.mark_unchanged();
        role.reopens.mark_unchanged();
        Some(role)
    }

    /// The engine if `source` waits to drop its acceleration for `mode: file_create`
    /// (see `DataAccelerator::recreate_awaits_writer`) and this instance now
    /// writes it.
    pub(super) async fn recreate_awaits_writer_and_writes(
        &self,
        source: &dyn AccelerationSource,
    ) -> Option<Arc<dyn crate::dataaccelerator::DataAccelerator>> {
        let acceleration = source.acceleration()?;
        let engine = self
            .df
            .accelerator_engine_registry()
            .get_accelerator_engine(acceleration.engine)
            .await?;
        (engine.recreate_awaits_writer(source)
            && engine
                .writer_role(source)
                .await
                .is_some_and(|role| *role.writes.borrow()))
        .then_some(engine)
    }

    /// Turns `true` once this instance writes `ds`'s shared acceleration. `None`
    /// when it already does, or no other instance can.
    async fn awaited_writer(&self, ds: &Dataset) -> Option<tokio::sync::watch::Receiver<bool>> {
        let engine = self
            .df
            .accelerator_engine_registry()
            .get_accelerator_engine(ds.acceleration.as_ref()?.engine)
            .await?;
        let writes = engine.writer_role(ds).await?.writes;
        let writing = *writes.borrow();
        (!writing).then_some(writes)
    }

    /// Returns how to load the dataset, retrying, when the full reload unregistered
    /// it and then failed to load its new configuration, or when a change of
    /// writer could not reopen it. An acceleration that cannot be initialized is
    /// not retried, as for an added dataset. `served` is the table a change of
    /// writer reopens, if one was registered when the reload began.
    async fn update_dataset_with_reload(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        bootstrap: AcceleratorBootstrap,
        cause: ReloadCause,
        served: Option<&TableInstance>,
    ) -> Option<LoadAgain> {
        // Defense in depth. Today the only caller is `apply_dataset_diff`, which
        // preflights through `initialize_datasets_accelerators` and skips a
        // refused dataset before it gets here. But both branches below mutate
        // accelerator state — `reload_accelerated_dataset` swaps it, the fallback
        // removes the dataset outright — so a second caller that forgot the
        // preflight would destroy the state of a dataset whose configuration
        // cannot deliver what it has already acknowledged. Cheap to check here,
        // and the running dataset is left as it was.
        if preflight_dataset(&ds, self.role(), &self.status, &self.spaced_tracer).is_err() {
            // `preflight_dataset` reported it.
            return (cause == ReloadCause::SourceRecovered).then_some(LoadAgain::Abandoned);
        }

        // A change of writer sets it once the table is its to replace.
        if cause == ReloadCause::Configuration {
            self.status
                .update_dataset(&ds.name, status::ComponentStatus::Refreshing);
        }

        // A recovery has changed nothing yet, and may be abandoned.
        if cause == ReloadCause::SourceRecovered {
            return self.reload_recovered_dataset(ds, bootstrap, served).await;
        }

        // Updating a dataset may cause the cached LogicalPlans to be
        // obsolete, so we remove them
        self.df.clear_cached_plans().await;

        // A reload can change what the dataset reads, so results read from its
        // previous contents must stop being served, and a query that
        // planned against the previous registration must not store its result.
        // Both of those read the table-change clock this marks. The replacement
        // below marks it again: this mark cannot reject a result whose read
        // starts after it and still lands on the old registration.
        self.invalidate_cached_results_for(&ds.name).await;

        if !matches!(
            self.stored_replica_table(&ds).await,
            Ok(data_accelerator_api::StoredReplicaTable::NotReplicated)
        ) {
            // A replacement may have been an instance-local acceleration with a schedule.
            if let Err(error) = Arc::clone(&self)
                .remove_dataset_or_view_schedule(&ds.name)
                .await
            {
                tracing::warn!(
                    "Failed to remove the old refresh schedule for dataset '{}': {error}",
                    ds.name
                );
            }
            // The caller queues the normal load with cancellation and backoff.
            // Its generation is installed over the table currently serving.
            return Some(LoadAgain::Over(bootstrap));
        }

        // A `mode: file_create` that waited for this instance to write the
        // dataset drops the acceleration now that it does: the accelerator
        // initializes the dataset again, rather than the table being swapped
        // for one over the same committed state.
        let recreate = cause == ReloadCause::WriterChanged
            && self
                .recreate_awaits_writer_and_writes(ds.as_ref())
                .await
                .is_some();

        match Arc::clone(&self)
            .load_dataset_connector(Arc::clone(&ds))
            .await
        {
            Ok(connector) => {
                // File accelerated datasets don't support hot reload. A hot reload keeps the
                // registered table serving until its replacement has loaded, so a dataset with
                // no registered table loads in place instead, and its views find it registered.
                // A change of writer reopens the same committed state of an
                // acceleration shared through one location, which the table it
                // replaces has stopped writing: the replacement is built while
                // that table keeps serving queries.
                if !recreate
                    && self.df.table_exists(&ds.name)
                    && (cause == ReloadCause::WriterChanged
                        || Self::accelerated_dataset_supports_hot_reload(&ds, &*connector))
                {
                    tracing::info!("Accelerated Dataset {} updating...", &ds.name);
                    match Arc::clone(&self)
                        .reload_accelerated_dataset(
                            Arc::clone(&ds),
                            Arc::clone(&connector),
                            bootstrap.clone(),
                            cause,
                            served,
                        )
                        .await
                    {
                        Ok(HotReload::Replaced { loaded }) => {
                            // Mark again now the swap has happened. The mark above
                            // stops results read before the reload from being served,
                            // but a query that started after it and read the
                            // previous registration finishes with a `read_started_at`
                            // the clock would accept, so its result must be rejected by
                            // a mark at the replacement itself. A plan built in between
                            // holds the previous table, so the plans are cleared again too.
                            self.finish_hot_reload(&ds.name, loaded).await;
                            return None;
                        }
                        // `reload_on_writer_changes` tries again.
                        Ok(HotReload::PutOff) => return None,
                        Ok(HotReload::Abandoned) => return Some(LoadAgain::Abandoned),
                        Ok(HotReload::Superseded) => {
                            return Some(LoadAgain::Anew {
                                connector,
                                recreate: false,
                            });
                        }
                        // A Spicepod change replaced or removed the table, so
                        // the error is not about what is registered now.
                        Err(err)
                            if cause == ReloadCause::WriterChanged
                                && !self.still_serves(&ds.name, served).await =>
                        {
                            tracing::debug!("Dataset {} changed while it reopened: {err}", ds.name);
                            return Some(LoadAgain::Anew {
                                connector,
                                recreate: false,
                            });
                        }
                        // The registered table serves the same committed state,
                        // so it stays while the replacement cannot be built
                        // yet. Its queries can fail while the store does, but
                        // unregistering it would fail every one until a reopen
                        // succeeds. `reload_on_writer_changes` tries again.
                        Err(err)
                            if cause == ReloadCause::WriterChanged
                                && !is_permanent_dataset_failure(&err) =>
                        {
                            let queries = self.queries_until_reopen(&ds.name).await;
                            let message = dataset_reopen_warning(&ds.name, queries, &err);
                            tracing::warn!("{message}");
                            self.status.update_dataset(
                                &ds.name,
                                status::ComponentStatus::error_with_message(message),
                            );
                            return None;
                        }
                        // The reason is the only thing that distinguishes a swap
                        // that could not be built from one whose acceleration
                        // never finished loading, and the fallback hides both.
                        Err(err) => tracing::warn!(
                            "Falling back to a full reload of dataset {}: {err}",
                            ds.name
                        ),
                    }
                }

                // The definition this reopens may no longer be the Spicepod's, so
                // the caller decides whether to load it.
                if cause == ReloadCause::WriterChanged {
                    return Some(LoadAgain::Anew {
                        connector,
                        recreate,
                    });
                }
                self.full_reload(&ds, connector, bootstrap, cause, false)
                    .await
                    .map(LoadAgain::Over)
            }
            Err(e) => {
                // A failed correction leaves its previous definition serving.
                // A successful correction can bind to the same provider through
                // another localpod alias, so provider identity cannot decide this.
                self.retain_after_failed_correction(&ds.name, cause).await;
                // `load_dataset_connector` set the error status for this failure.
                // Only the hot-reload context it cannot know is added here (#12365).
                tracing::error!("Unable to update dataset {}: {e}", ds.name);
                None
            }
        }
    }

    /// If a correction stops before unregistering the old table, future
    /// changes must still follow its definition. A sink can also be
    /// registered for its first write without a table in the catalog.
    async fn retain_after_failed_correction(&self, name: &TableReference, cause: ReloadCause) {
        if cause == ReloadCause::Configuration
            && let Some(app) = self.dataset_loads.standing(name)
            // First use publishes the table before removing its pending entry.
            && (self.df.awaits_first_use(name).await || self.df.table_exists(name))
        {
            self.dataset_loads
                .stands(name, &app, self.dataset_loads.is_refused(name));
        }
    }

    /// Whether the table registered as `name` refuses full-text search until it is reloaded
    /// with its source.
    async fn full_text_awaits_source(&self, name: &TableReference) -> bool {
        self.df
            .get_accelerated_table_provider_of(name)
            .await
            .is_ok_and(|provider| {
                spice_table::find_layer::<crate::accelerated::AcceleratedTable>(
                    provider.as_ref(),
                    spice_table::LayerWalk::Read,
                )
                .is_some_and(crate::accelerated::AcceleratedTable::full_text_awaits_source)
            })
    }

    /// Drops what queries cached from the table a hot reload replaced, and reports the
    /// replacement ready if it is `loaded`. One that has not loaded yet publishes `Ready`
    /// itself once it has, as on initial load.
    async fn finish_hot_reload(&self, name: &TableReference, loaded: bool) {
        self.df.clear_cached_plans().await;
        self.invalidate_cached_results_for(name).await;
        if loaded {
            self.status
                .update_dataset(name, status::ComponentStatus::Ready);
        }
    }

    /// Replaces the table of `ds` registered without its source by one with it, if the
    /// source can still be read with the schema the acceleration holds. Until that is
    /// known nothing is changed or reported, and [`LoadAgain::Abandoned`] is returned if
    /// it is not so. `None` as for [`Self::update_dataset_with_reload`].
    async fn reload_recovered_dataset(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        bootstrap: AcceleratorBootstrap,
        served: Option<&TableInstance>,
    ) -> Option<LoadAgain> {
        // Either is taken up by the reload its own change asks for.
        if !matches!(
            self.stored_replica_table(&ds).await,
            Ok(data_accelerator_api::StoredReplicaTable::NotReplicated)
        ) || self
            .recreate_awaits_writer_and_writes(ds.as_ref())
            .await
            .is_some()
        {
            return Some(LoadAgain::Abandoned);
        }
        let connector = match self.build_dataset_connector(Arc::clone(&ds)).await {
            Ok(connector) => connector,
            Err(err) => {
                tracing::debug!("Dataset {} stays without its source: {err}", ds.name);
                return Some(LoadAgain::Abandoned);
            }
        };
        match Arc::clone(&self)
            .reload_accelerated_dataset(
                Arc::clone(&ds),
                Arc::clone(&connector),
                bootstrap,
                ReloadCause::SourceRecovered,
                served,
            )
            .await
        {
            Ok(HotReload::Replaced { loaded }) => {
                self.finish_hot_reload(&ds.name, loaded).await;
                None
            }
            Ok(HotReload::PutOff) => None,
            Ok(HotReload::Abandoned) => Some(LoadAgain::Abandoned),
            // The reload had begun to change what is now another table's, so that table is
            // loaded again, as after a change of writer.
            Ok(HotReload::Superseded) => Some(LoadAgain::Anew {
                connector,
                recreate: false,
            }),
            Err(_) if !self.still_serves(&ds.name, served).await => Some(LoadAgain::Anew {
                connector,
                recreate: false,
            }),
            // The registered table keeps serving, but its tasks have stopped, so
            // `reload_on_writer_changes` tries again.
            Err(err) => {
                let queries = self.queries_until_reopen(&ds.name).await;
                let message = dataset_reopen_warning(&ds.name, queries, &err);
                tracing::warn!("{message}");
                self.status.update_dataset(
                    &ds.name,
                    status::ComponentStatus::error_with_message(message),
                );
                None
            }
        }
    }

    /// The source of `ds`, read through `connector`, and `ds` with the settings inferred
    /// from it, if registering with it leaves the existing acceleration as it is. `None`
    /// when the source cannot be read, or when registration would defer it, or evolve,
    /// recreate or refuse a changed schema. Reports and changes nothing.
    pub(crate) async fn recovered_source(
        &self,
        ds: Arc<Dataset>,
        connector: &Arc<dyn DataConnector>,
    ) -> Option<(Arc<Dataset>, FederatedTable)> {
        let name = ds.name.clone();
        let stays = |reason: &dyn std::fmt::Display| {
            tracing::debug!("Dataset {name} stays without its source: {reason}");
        };
        let provider = match connector
            .read_provider(&RuntimeConnectorContext::for_dataset(&ds), &ds)
            .await
        {
            Ok(provider) => provider,
            Err(err) => {
                stays(&err);
                return None;
            }
        };
        let refresh_mode =
            connector.resolve_refresh_mode(ds.acceleration.as_ref().and_then(|a| a.refresh_mode));
        let allow_schema_mismatch = Self::allows_schema_mismatch(&ds, &**connector);
        let ds = Self::apply_inferred_acceleration(ds, &provider.schema(), refresh_mode);
        let source = ConnectorRefreshSource::new_arc(Arc::clone(connector), Arc::clone(&ds));
        if !FederatedTable::registers_unchanged(&ds.spec, &provider, &source, allow_schema_mismatch)
            .await
        {
            stays(&"its schema differs from the acceleration's");
            return None;
        }
        let provider = runtime_table::table_provider_with_spicepod_metadata(
            provider,
            &ds.metadata,
            &ds.columns,
        );
        match self
            .df
            .registers_unchanged(
                &ds,
                connector,
                FederatedTable::new_unchecked(Arc::clone(&provider)),
            )
            .await
        {
            Ok(true) => Some((ds, FederatedTable::new_unchecked(provider))),
            Ok(false) => {
                stays(&"its schema differs from the acceleration's");
                None
            }
            Err(err) => {
                stays(&err);
                None
            }
        }
    }

    /// Unregisters `ds` and loads it once, after initializing its acceleration
    /// again if `recreate`. For a change of writer `bootstrap` is a claim
    /// ([`DataFusion::claim_for_reload`]), and nothing is loaded once it is revoked.
    /// Returns the bootstrap to go on loading it with if the table is gone and the load
    /// failed.
    async fn full_reload(
        self: &Arc<Self>,
        ds: &Arc<Dataset>,
        connector: Arc<dyn DataConnector>,
        bootstrap: AcceleratorBootstrap,
        cause: ReloadCause,
        recreate: bool,
    ) -> Option<AcceleratorBootstrap> {
        // A consumed bootstrap cannot describe storage after a failed replacement.
        // Drain that generation and initialize a fresh one rather than reuse its status.
        let claim = recreate.then(|| bootstrap.clone());
        let consumed = cause == ReloadCause::Configuration && bootstrap.is_consumed();
        let bootstrap = if consumed || recreate {
            let unowned = BootstrapStatus::None.into();
            if !Arc::clone(self)
                .remove_dataset_with_bootstrap(
                    ds.name.clone(),
                    ds.acceleration.as_ref(),
                    CacheInvalidation::Reload,
                    claim.as_ref().unwrap_or(&unowned),
                )
                .await
            {
                self.retain_after_failed_correction(&ds.name, cause).await;
                return None;
            }
            // The dataset is removed now, so a failed initialization
            // is retried as at startup when it is transient, rather
            // than leave the dataset unloaded until the next restart.
            let mut initialized = self
                .initialize_accelerators(std::slice::from_ref(ds), claim.as_ref())
                .await;
            match initialized.remove(&ds.name) {
                Some(Ok(initialized)) => claim.unwrap_or(initialized),
                Some(Err(err)) => {
                    return match claim {
                        // Still the claim's to initialize.
                        Some(claim) => retries_initialization(&err).then_some(claim),
                        None => self.retried_initialization(ds, &err),
                    };
                }
                None => return None,
            }
        } else {
            bootstrap
        };
        if !Arc::clone(self)
            .remove_dataset_with_bootstrap(
                ds.name.clone(),
                ds.acceleration.as_ref(),
                CacheInvalidation::Reload,
                &bootstrap,
            )
            .await
        {
            self.retain_after_failed_correction(&ds.name, cause).await;
            return None;
        }

        let initialized = DatasetInitialization::plan_eager(
            Arc::clone(ds),
            Arc::clone(self),
            connector,
            bootstrap.clone(),
            None,
            None,
        )
        .initialize()
        .await
        .map(|_ready| ());

        // The registration this dataset reads through has just been
        // replaced, so mark the table again: a query that began after
        // the mark at the top of this reload, and read the registration
        // being replaced, would otherwise store a result the clock
        // accepts as fresh.
        self.invalidate_cached_results_for(&ds.name).await;

        // What revoked it reports the dataset's status.
        if bootstrap.is_revoked_claim() {
            return None;
        }
        // The serving table is gone, so the new configuration loads
        // like an added dataset's, retrying until its source answers.
        if let Err(e) = initialized {
            self.status.update_dataset(
                &ds.name,
                status::ComponentStatus::error_with_message(e.to_string()),
            );
            return Some(bootstrap);
        }
        None
    }

    /// Marks the results-cache table clock for `dataset`, so results read from
    /// what it held before this point stop being served and a result
    /// read before it cannot be stored as fresh afterwards.
    ///
    /// Degrade and continue, as the write paths that mark the same clock do: a
    /// reload that could not mark it still has to finish, and the warning is how
    /// an operator learns that queries may keep being answered from the previous
    /// contents until `item_ttl` expires.
    async fn invalidate_cached_results_for(&self, dataset: &TableReference) {
        self.invalidate_cached_results_because(dataset, CacheInvalidation::Reload)
            .await;
    }

    /// [`Self::invalidate_cached_results_for`], for a caller that is unloading the
    /// dataset rather than reloading it — which is what the warning on the degrade
    /// path has to say, because the two leave the operator observing different
    /// things: a reload keeps answering from the previous contents, an unload keeps
    /// answering at all.
    async fn invalidate_cached_results_because(
        &self,
        dataset: &TableReference,
        cause: CacheInvalidation,
    ) {
        let caching = self.df.caching();
        // Reload and unload hard-evict results, including raw SQL hits served before planning.
        let outcome = caching.invalidate_for_table(dataset.clone()).await;

        if let Err(e) = outcome {
            tracing::warn!("{}", cache_invalidation_warning(dataset, cause, &e));
        }
    }

    fn accelerated_dataset_supports_hot_reload(
        ds: &Dataset,
        connector: &dyn DataConnector,
    ) -> bool {
        let Some(acceleration) = &ds.acceleration else {
            return false;
        };

        if !acceleration.enabled {
            return false;
        }

        // Datasets that configure changes and are file-accelerated automatically keep track of changes that survive restarts.
        // Thus we don't need to "hot reload" them to try to keep their data intact.
        if connector.supports_changes_stream()
            && ds.is_file_accelerated()
            && connector.resolve_refresh_mode(acceleration.refresh_mode) == RefreshMode::Changes
        {
            return false;
        }

        // File accelerated datasets don't support hot reload.
        if ds.is_file_accelerated() {
            return false;
        }

        true
    }

    /// Resolve executor partition scoping for `ds` before creating its accelerated table.
    ///
    /// On an executor node (partition assignments present) with a `partition_by`
    /// configured dataset, returns `Some` partition expressions, one per partition
    /// assigned to this executor, which its load acknowledges to the scheduler.
    ///
    /// When the cluster's executors share the acceleration through one location
    /// (`DataAccelerator::executors_share`), `ds` keeps its `partition_by` and
    /// the expressions filter nothing: the executor holding the dataset's writer
    /// lease loads all of it, and every executor serves any partition from the
    /// shared copy. The second value is then `false`.
    ///
    /// Otherwise the dataset comes back with `partition_by` cleared, and the
    /// second value is `true`: `combine_partition_exprs` turns the expressions
    /// into the load's filter. `Some(empty)` — no partition assigned — resolves
    /// downstream to a `false` predicate (load no rows) rather than an unfiltered
    /// full-table load. Off an executor, or without `partition_by`, `ds` comes
    /// back unchanged with `None` (not partition-scoped; retrieve everything).
    async fn resolve_executor_partition_scoping(
        &self,
        ds: Arc<Dataset>,
    ) -> (Arc<Dataset>, Option<Vec<datafusion_expr::Expr>>, bool) {
        let Some(acceleration) = ds
            .acceleration
            .as_ref()
            .filter(|acc| !acc.partition_by.is_empty())
        else {
            return (ds, None, false);
        };
        let Some(assignments) = self.partition_assignments() else {
            return (ds, None, false);
        };
        let shared = match self
            .accelerator_engine_registry
            .get_accelerator_engine(acceleration.engine)
            .await
        {
            Some(accelerator) => accelerator.executors_share(ds.as_ref()),
            None => false,
        };

        let assignments = assignments.read().await;
        let resolved = ds.name.clone().resolve(
            crate::datafusion::SPICE_DEFAULT_CATALOG,
            crate::datafusion::SPICE_DEFAULT_SCHEMA,
        );
        let assigned = assignments.get(&resolved).cloned().unwrap_or_default();
        tracing::debug!(
            "For table={}, {} partition(s) assigned.",
            ds.name,
            assigned.len(),
        );

        if shared {
            return (ds, Some(assigned), false);
        }

        // Clear partition_by: this executor serves its assigned partitions as one table.
        let mut ds_mod = (*ds).clone();
        if let Some(acc) = ds_mod.acceleration.as_mut() {
            acc.partition_by = vec![];
        }
        (Arc::new(ds_mod), Some(assigned), true)
    }

    async fn reload_accelerated_dataset(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        connector: Arc<dyn DataConnector>,
        bootstrap: AcceleratorBootstrap,
        cause: ReloadCause,
        served: Option<&TableInstance>,
    ) -> Result<HotReload> {
        // The source is resolved exactly as on initial load, so the replacement is
        // the definition the acceleration was built with (a change of writer opens
        // the copy another instance built), and a source that cannot be read
        // leaves the replacement serving that copy.
        let recovered = cause == ReloadCause::SourceRecovered;
        let (ds, federated_table) = if recovered {
            let Some(source) = self.recovered_source(ds, &connector).await else {
                return Ok(HotReload::Abandoned);
            };
            source
        } else {
            let resolved_refresh_mode = connector
                .resolve_refresh_mode(ds.acceleration.as_ref().and_then(|a| a.refresh_mode));
            let allow_schema_mismatch = Self::allows_schema_mismatch(&ds, &*connector);
            self.federated_table_or_existing_acceleration(
                ds,
                &connector,
                resolved_refresh_mode,
                allow_schema_mismatch,
                false,
            )
            .await?
        };

        if cause.reopens() {
            // Before the check below, so that nothing separates it from the reload.
            if recovered {
                self.df.clear_cached_plans().await;
                self.invalidate_cached_results_for(&ds.name).await;
            }
            if served.is_none() || !self.still_serves(&ds.name, served).await {
                return Ok(if recovered {
                    HotReload::Abandoned
                } else {
                    HotReload::Superseded
                });
            }
            if self.dataset_loads.is_changing(&ds.name) {
                return Ok(if recovered {
                    HotReload::Abandoned
                } else {
                    HotReload::PutOff
                });
            }
            self.status
                .update_dataset(&ds.name, status::ComponentStatus::Refreshing);
        }

        // Remove the schedule if the dataset has one, to prevent scheduling while the dataset is being updated.
        Arc::clone(&self)
            .remove_dataset_or_view_schedule(&ds.name)
            .await?;

        // Mirror the initial-load path: on an executor, scope the recreated table
        // to this node's assigned partitions so a hot reload doesn't load the full
        // source table (or duplicate it across executors).
        let (ds, assigned, filters_load) = self.resolve_executor_partition_scoping(ds).await;
        let initial_partition_filters = assigned
            .filter(|_| filters_load)
            .map(combine_partition_exprs);

        // A change of writer replaces a table that may still write: this
        // instance may hold the dataset's writer lease again by now, having
        // lost it only for as long as its location could not be reached. The
        // engine hands the table over to its replacement, so a write still
        // running through the registered table ends before the replacement
        // reads the stored state, and the registered table refuses the writes
        // sent to it afterwards. Held until the replacement is created.
        let hand_over = if cause.reopens() {
            self.hand_over_registered_acceleration(&ds).await
        } else {
            None
        };

        // create new accelerated table for updated data connector
        let created = self
            .df
            .create_accelerated_table(
                &ds,
                Arc::clone(&connector),
                federated_table,
                self.secrets(),
                bootstrap,
                initial_partition_filters,
                served,
            )
            .await;
        let accelerated_table = match created {
            Err(crate::datafusion::Error::DatasetChanged { .. }) => {
                return Ok(if self.still_serves(&ds.name, served).await {
                    HotReload::PutOff
                } else {
                    HotReload::Superseded
                });
            }
            created => created.context(UnableToCreateAcceleratedTableSnafu {
                dataset: ds.name.clone(),
            })?,
        };
        drop(hand_over);

        let refresher = accelerated_table.table().refresher();

        if cause.reopens() {
            // A change of writer reopens the committed state the registered
            // table serves, so a replacement of a loaded acceleration is loaded
            // too and answers queries at once, rather than refusing them until
            // it resumes. One that has not loaded is not ready until its own
            // load completes, which publishes `Ready`: the flag is set before
            // that status, so reading it after this status cannot lose it.
            // One whose search index is not filled yet answers queries, refuses
            // searches, and is not ready until the index is filled.
            if let Some(registered) = self.registered_refresher(&ds.name).await {
                refresher.continue_from(&registered);
            }
            let ready = || refresher.initial_load_completed() && refresher.indexes_filled();
            if !ready() {
                self.status
                    .update_dataset(&ds.name, status::ComponentStatus::Refreshing);
                if ready() {
                    self.status
                        .update_dataset(&ds.name, status::ComponentStatus::Ready);
                }
            }
        }

        // Wait for the accelerated table to be ready. A change of writer opens
        // the committed state the location already holds, so its replacement
        // serves at once: a new writer resumes from the last commit, and a
        // dataset refreshed in full refreshes on its own schedule.
        if cause == ReloadCause::Configuration
            && let Some(completion) = refresher.refresh_completion()
        {
            await_hot_reload_initial_refresh(
                &ds.name,
                &|| refresher.initial_load_completed(),
                completion.any(),
                &self.status.shutdown_token(),
                HOT_RELOAD_INITIAL_REFRESH_TIMEOUT,
            )
            .await?;
        }

        // recreate the scheduler, which also recreates with any updated parameters
        Arc::clone(&self)
            .create_dataset_or_view_schedule(Arc::clone(&ds))
            .await?;

        tracing::debug!("Accelerated table for dataset {} is ready", ds.name);

        // Hot reload doesn't bootstrap from snapshot
        DatasetInitialization::plan_eager(
            ds,
            Arc::clone(&self),
            Arc::clone(&connector),
            BootstrapStatus::None,
            None,
            Some(accelerated_table),
        )
        .initialize()
        .await?;

        // A configuration reload has waited for its initial load above. A replica whose index
        // is not filled yet publishes `Ready` once it is.
        Ok(HotReload::Replaced {
            loaded: (cause == ReloadCause::Configuration || refresher.initial_load_completed())
                && refresher.indexes_filled(),
        })
    }

    /// Ask the engine that accelerates `ds` to make the table it creates next
    /// for `ds` take over from the one registered for it
    /// ([`data_accelerator_api::DataAccelerator::hand_over_to_next_table`]).
    /// `None` when no accelerated table is registered for `ds`, which leaves
    /// nothing to take over from.
    async fn hand_over_registered_acceleration(
        &self,
        ds: &Dataset,
    ) -> Option<Box<dyn std::any::Any + Send + Sync>> {
        let acceleration = ds.acceleration.as_ref()?;
        let engine = self
            .df
            .accelerator_engine_registry()
            .get_accelerator_engine(acceleration.engine)
            .await?;
        let registered = self
            .df
            .get_accelerated_table_provider_of(&ds.name)
            .await
            .ok()?;
        let accelerated = spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
            registered.as_ref(),
            spice_table::LayerWalk::Read,
        )?;
        Some(engine.hand_over_to_next_table(ds, &accelerated.get_accelerator()))
    }

    /// The refresher of the acceleration registered for `dataset`.
    async fn registered_refresher(
        &self,
        dataset: &TableReference,
    ) -> Option<Arc<runtime_table::accelerated::refresh::Refresher>> {
        let table = self
            .df
            .get_accelerated_table_provider_of(dataset)
            .await
            .ok()?;
        spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
            table.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .map(runtime_table::accelerated::AcceleratedTable::refresher)
    }

    /// Whether this instance writes `dataset` since a change of `role`, and the table
    /// registered for it was opened as a replica before that.
    async fn opened_before_writing(
        &self,
        dataset: &TableReference,
        role: Option<&data_accelerator_api::WriterRole>,
    ) -> bool {
        if !role
            .is_some_and(|role| role.writes.has_changed().unwrap_or(false) && *role.writes.borrow())
        {
            return false;
        }
        let Ok(table) = self.df.get_accelerated_table_provider_of(dataset).await else {
            return false;
        };
        spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
            table.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .is_some_and(|accelerated| accelerated.takes_shared_writes() == Some(false))
    }

    /// What queries of `dataset` get from its registered table, if it has one,
    /// while it cannot be replaced yet.
    async fn queries_until_reopen(&self, dataset: &TableReference) -> QueriesUntilReopen {
        if !self.df.table_exists(dataset) {
            return QueriesUntilReopen::Refused;
        }
        let Ok(table) = self.df.get_accelerated_table_provider_of(dataset).await else {
            return QueriesUntilReopen::MayBeStale;
        };
        let Some(accelerated) = spice_table::find_layer::<
            runtime_table::accelerated::AcceleratedTable,
        >(table.as_ref(), spice_table::LayerWalk::Read) else {
            return QueriesUntilReopen::MayBeStale;
        };
        if accelerated.not_ready_error().is_some()
            || cayenne_refuses_work_until_reload(&accelerated.get_accelerator()).await
        {
            QueriesUntilReopen::Refused
        } else {
            QueriesUntilReopen::MayBeStale
        }
    }

    /// Resolve a deferral schema for `ds` without contacting the
    /// source. Priority:
    /// 1. Connector factory's `static_schema()` — for connectors that
    ///    intrinsically know their schema from configuration alone.
    /// 2. User-declared `columns:` in the spicepod, when the factory
    ///    does not provide a static schema.
    ///
    /// Returns `None` if neither source yields a schema, in which
    /// case the dataset must take the eager path.
    pub(crate) async fn try_static_schema_for_dataset(
        &self,
        ds: &Dataset,
    ) -> Option<arrow_schema::SchemaRef> {
        // We must NOT construct the connector here — deferred bring-up
        // exists precisely to skip that work at startup. We only
        // resolve `ConnectorParams` (no I/O) so the factory can decide
        // based on configuration.
        let source = ds.source();
        let factory = dataconnector::get_connector_factory(source).await?;

        let params = ConnectorParamsBuilder::for_dataset(source.into(), ds)
            .build(self.secrets(), self.tokio_io_runtime())
            .await
            .ok()?;

        if let Some(schema) = factory.static_schema(&params, ds) {
            return Some(schema);
        }

        // Fallback: honor the user-declared `columns:` schema. The
        // first-query swap validates it against the live source
        // schema and fails fast on mismatch.
        match crate::component::dataset::declared_schema::declared_schema_for(ds) {
            Ok(schema) => schema,
            Err(err) => {
                tracing::warn!(
                    dataset = %ds.name,
                    error = %err,
                    "Declared `columns:` schema is invalid; falling back to eager registration."
                );
                None
            }
        }
    }

    pub(crate) async fn get_dataconnector_from_dataset(
        &self,
        ds: Arc<Dataset>,
    ) -> Result<Arc<dyn DataConnector>> {
        // A dataset that reads acceleration snapshots is served only from its
        // acceleration; its source supplies nothing but the snapshot's schema.
        if ds.is_snapshot_source() {
            return Ok(Arc::new(
                dataconnector::snapshot_source::SnapshotSourceConnector::new(ds),
            ));
        }

        let source = ds.source();

        // Resolve the connector before building parameters. The builder resolves it too — it
        // reads the factory's prefix and parameter list — and fails with
        // `InvalidConnectorType`, which names no alternative, so it used to answer every
        // typo'd `from:` before `UnknownDataConnector` could. See #12415.
        if dataconnector::get_connector_factory(source).await.is_none() {
            return Err(unknown_data_connector(source).await);
        }

        let params = ConnectorParamsBuilder::for_dataset(source.into(), &ds)
            .build(self.secrets(), self.tokio_io_runtime())
            .await
            .context(UnableToInitializeDataConnectorSnafu)?;

        // Unlike most other data connectors, the localpod connector needs a reference to the current DataFusion instance.
        if source == LOCALPOD_DATACONNECTOR {
            return Ok(Arc::new(LocalPodConnector::new(Arc::clone(&self.df))));
        }

        let mut data_connector = if let Some(dc) = dataconnector::create_new_connector(
            source,
            params,
            &RuntimeConnectorContext::for_dataset(&ds),
        )
        .await
        {
            dc.context(UnableToInitializeDataConnectorSnafu {})?
        } else {
            // Only reachable if the connector is deregistered between the check above and
            // this lookup; report the same error rather than a second, blunter one.
            return Err(unknown_data_connector(source).await);
        };

        // Innermost of the stream decorators, so the properties Drasi receives
        // are the source table's own columns. Wrapping outside the embedding
        // decorator would instead publish every computed embedding vector as a
        // node property.
        if let Some(drasi) = ds.drasi.clone().filter(is_drasi_forwarding) {
            tracing::warn!(
                "Drasi change forwarding (Alpha) is in preview and should not be used in production."
            );

            let delivery = crate::drasi::sink_for_dataset(&ds, &drasi)
                .await
                .map_err(|e| crate::Error::UnableToInitializeDataConnector {
                    source: Box::new(e),
                })?;

            data_connector = Arc::new(crate::drasi::connector::DrasiConnector::new(
                data_connector,
                delivery,
            ));
        }

        if ds.has_embeddings() {
            data_connector = Arc::new(EmbeddingConnector::new(
                data_connector,
                Arc::clone(&self.embeds),
                self.secrets(),
                Arc::clone(&self.status),
            ));
        }

        // Cayenne's native index needs no wrapper: the acceleration writes and
        // reads it, and it requires no primary key. It keeps its runs in the
        // state location, so the Tantivy storage settings do not apply.
        if ds.has_full_text_column() && ds.uses_native_full_text(self.cayenne_vnext()) {
            for column in &ds.columns {
                let Some(config) = column.full_text_search.as_ref().filter(|c| c.enabled) else {
                    continue;
                };
                if config.index_store.is_some() || config.index_directory.is_some() {
                    tracing::warn!(
                        "Dataset '{}' column '{}' sets `full_text_search.index_store` or `index_directory`, which Cayenne's native full-text index ignores: it keeps its index in `runtime.state.location`. Remove these settings.",
                        ds.name,
                        column.name
                    );
                }
            }
        }
        if ds.has_full_text_column() && !ds.uses_native_full_text(self.cayenne_vnext()) {
            #[cfg(feature = "elasticsearch")]
            if ds.fts_engine() == Some("elasticsearch") {
                use crate::search::full_text::elasticsearch::ElasticsearchFullTextConnector;
                data_connector = Arc::new(
                    ElasticsearchFullTextConnector::try_new(
                        data_connector,
                        &ds,
                        self.secrets(),
                        self.cayenne_vnext(),
                    )
                    .await
                    .context(UnableToInitializeDataConnectorSnafu)?,
                );
            } else {
                data_connector =
                    Arc::new(FullTextConnector::new(data_connector, self.cayenne_vnext()));
            }
            #[cfg(not(feature = "elasticsearch"))]
            {
                data_connector =
                    Arc::new(FullTextConnector::new(data_connector, self.cayenne_vnext()));
            }
        }

        if data_connector.initialization().is_on_trigger() {
            data_connector = Arc::new(DeferredConnector::new(data_connector));
        }

        Ok(data_connector)
    }

    async fn register_dataset(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        register_dataset_ctx: RegisterDatasetContext,
    ) -> Result<()> {
        let RegisterDatasetContext {
            data_connector,
            federated_read_table,
            source,
            accelerated_table,
            bootstrap_status,
        } = register_dataset_ctx;

        let replicate = ds.replication.as_ref().is_some_and(|r| r.enabled);
        // FEDERATED TABLE
        if !ds.is_accelerated() || bootstrap_status.is_pending() {
            // `on_schema_change` only governs accelerated datasets in v1: federated
            // queries always reflect the live source schema, so the policy is inert.
            if !ds.is_accelerated()
                && ds.on_schema_change != crate::component::dataset::OnSchemaChange::Block
            {
                tracing::warn!(
                    dataset = %ds.name,
                    "`on_schema_change: {policy}` has no effect on non-accelerated datasets; it applies to accelerated datasets only",
                    policy = ds.on_schema_change,
                );
            }

            let ds_name: TableReference = ds.name.clone();
            self.df
                .register_table(
                    Arc::clone(&ds),
                    crate::datafusion::Table::Federated {
                        data_connector,
                        federated_read_table,
                        generation: if bootstrap_status.is_pending() {
                            crate::datafusion::FederatedGeneration::SnapshotRestore
                        } else {
                            crate::datafusion::FederatedGeneration::Drain
                        },
                    },
                )
                .await
                .context(UnableToAttachDataConnectorSnafu {
                    data_connector: source.clone(),
                    connector_component: ConnectorComponent::from(ds.as_ref()),
                })?;

            self.status
                .update_dataset(&ds_name, status::ComponentStatus::Ready);

            return Ok(());
        }

        // Apply partition filters if assigned (Executor mode). `None` means the
        // dataset is not partition-scoped (retrieve everything); in executor
        // partitioned mode this is `Some`, so an executor with no assigned
        // partition gets `Some(empty)` — a `false` predicate that loads no rows —
        // rather than an unfiltered full load.
        let (ds, assigned, filters_load) = self.resolve_executor_partition_scoping(ds).await;
        // The partitions the initial load reads (or, on a copy the executors
        // share, serves), one expression each, and the sequence its ack
        // carries, taken before any later reload of the table takes one.
        let initial_load = assigned.clone().map(|assigned| {
            let load_sequence = self
                .executor_outbound_broadcaster()
                .map_or(0, |b| b.next_load_sequence());
            (load_sequence, assigned)
        });
        let initial_partition_filters = assigned
            .filter(|_| filters_load)
            .map(combine_partition_exprs);

        // ACCELERATED TABLE
        let acceleration_settings =
            ds.acceleration
                .as_ref()
                .ok_or_else(|| Error::ExpectedAccelerationSettings {
                    name: ds.name.to_string(),
                })?;
        let accelerator_engine = acceleration_settings.engine;

        // `write_mode: write_back` commits to the local accelerator and a delivery
        // worker carries the write to the federated source afterwards, so the source
        // lags. Require `replication.enabled` as the user's explicit opt-in to that,
        // and to the source's own changes arriving over the change stream.
        if acceleration_settings.write_mode == spicepod::acceleration::WriteMode::WriteBack
            && !replicate
        {
            crate::AcceleratedWriteBackWithoutReplicationSnafu {
                dataset_name: ds.name.to_string(),
            }
            .fail()?;
        }
        // Writes kept only in the acceleration would be overwritten by the changes a
        // change stream applies for the same keys. The connector's default counts:
        // a CDC source refreshes by changes when `refresh_mode` is omitted.
        if acceleration_settings.write_mode == spicepod::acceleration::WriteMode::Acceleration
            && data_connector.resolve_refresh_mode(acceleration_settings.refresh_mode)
                == RefreshMode::Changes
        {
            crate::AccelerationWriteModeWithChangesSnafu {
                dataset_name: ds.name.to_string(),
            }
            .fail()?;
        }
        if let Some((param, writes)) = pk_conflict_detection_refusal(
            acceleration_settings,
            data_connector.resolve_refresh_mode(acceleration_settings.refresh_mode),
            crate::datafusion::select_accelerated_write_mode(
                ds.source(),
                ds.access().allows_write(),
                acceleration_settings.write_mode,
            ),
        ) {
            crate::PkConflictDetectionDisabledSnafu {
                dataset_name: ds.name.to_string(),
                connector: ds.source().to_string(),
                param,
                consequence: writes.consequence(),
                advice: pk_conflict_detection_advice(acceleration_settings),
            }
            .fail()?;
        }

        self.accelerator_engine_registry
            .get_accelerator_engine(acceleration_settings.engine)
            .await
            .context(AcceleratorEngineNotAvailableSnafu {
                name: accelerator_engine.to_string(),
            })?;

        // The accelerated refresh task will set the dataset status to `Ready` once it finishes loading.
        self.status
            .update_dataset(&ds.name, status::ComponentStatus::Refreshing);
        let notifier = self
            .df
            .register_table(
                Arc::clone(&ds),
                crate::datafusion::Table::Accelerated {
                    source: data_connector,
                    federated_read_table,
                    accelerated_table: accelerated_table.map(Box::new),
                    secrets: self.secrets(),
                    bootstrap_status,
                    initial_partition_filters,
                },
            )
            .await
            .context(UnableToAttachDataConnectorSnafu {
                data_connector: source.clone(),
                connector_component: ConnectorComponent::from(ds.as_ref()),
            })?;

        if notifier.is_some() {
            // spawn a background task to wait for the accelerated table to be ready before acking its partitions
            let runtime = ds.runtime();
            let runtime_status = Arc::clone(&self.status);
            let ds = Arc::clone(&ds);
            let dataset_name = ds.name.to_string();
            let dataset_table_ref = ds.name.clone();
            let broadcaster = runtime.executor_outbound_broadcaster();
            let resolved_name = ds.name.clone().resolve(
                crate::datafusion::SPICE_DEFAULT_CATALOG,
                crate::datafusion::SPICE_DEFAULT_SCHEMA,
            );
            tokio::task::spawn(async move {
                // Gate on the dataset's status reaching `Ready` rather than on
                // the refresh completion: the ack reports the partitions this
                // executor serves, and the dataset is only servable once its
                // status has been published.
                // A shutdown before the dataset became ready means the initial
                // load never finished: there is no partition state worth acking.
                if runtime_status
                    .wait_for_dataset_ready(&dataset_table_ref)
                    .await
                    == runtime_status::WaitOutcome::ShuttingDown
                {
                    return;
                }
                // After the executor's initial load for this dataset finishes,
                // ack the scheduler with the partition expressions that load
                // read. This is the executor → scheduler readiness signal that
                // lets the scheduler flip the dataset to `Ready` once every
                // assigned partition has at least one executor ack.
                //
                // Send the ack even when the assignment is empty or absent —
                // empty-source / zero-partition datasets still need an ack to
                // trip the scheduler-side `updated_at > 0` shortcut in
                // `PartitionLoadTracker::is_table_loaded`. Always send the
                // canonical (resolved) table name so the scheduler can match
                // the ack against the registered dataset regardless of how
                // the user spelled the table in their spicepod.
                if let Some(b) = broadcaster {
                    let (load_sequence, bytes) = initial_load.as_ref().map_or_else(
                        || (0, Vec::new()),
                        |(load_sequence, assigned)| {
                            (
                                *load_sequence,
                                runtime_cluster::encode_partition_exprs(assigned, &dataset_name),
                            )
                        },
                    );
                    let table_name = resolved_name.to_string();
                    // Statistics flow via the periodic ExecutorStatistics reporter,
                    // not this readiness ack.
                    let sent = b
                        .broadcast_partitions_loaded(table_name.clone(), bytes, load_sequence)
                        .await;
                    if sent == 0 {
                        // Fast initial loads can finish before any scheduler
                        // control stream is connected; the broadcaster caches
                        // the ack and replays it on scheduler connect.
                        tracing::info!(
                            "Initial PartitionsLoaded for {table_name} cached; no scheduler connected yet, will replay on connect"
                        );
                    } else {
                        tracing::info!(
                            "Broadcast initial PartitionsLoaded for {table_name} to {sent} scheduler(s)"
                        );
                    }
                }
                // Partitions assigned after the initial load read its filters
                // and before the table registered were not loaded: load them.
                if let Some((_, assigned)) = &initial_load
                    && let Err(e) = runtime
                        .load_partitions_assigned_during_initial_load(
                            resolved_name.clone(),
                            assigned,
                        )
                        .await
                {
                    tracing::warn!(
                        "Failed to load the partitions of {dataset_name} assigned during its initial load: {e}"
                    );
                }
            });

            // The schedule waits only for the initial load to end, so a scheduled refresh
            // can still recover a dataset whose initial load failed. Removing the dataset's
            // schedule during the load cancels the wait.
            let runtime = ds.runtime();
            let runtime_status = Arc::clone(&self.status);
            let waiter = self.register_dataset_schedule_waiter(&ds.name);
            tokio::task::spawn(async move {
                let outcome = tokio::select! {
                    () = waiter.cancelled() => return,
                    outcome = runtime_status.wait_for_dataset_loaded_or_failed(&ds.name) => outcome,
                };
                if outcome == runtime_status::WaitOutcome::ShuttingDown {
                    return;
                }
                let dataset_name = ds.name.to_string();
                if let Err(e) = runtime
                    .create_dataset_schedule_after_initial_load(ds, &waiter)
                    .await
                {
                    tracing::error!("Failed to create dataset schedule for '{dataset_name}': {e}");
                }
            });
        }

        Ok(())
    }

    /// An installed declaration may have been refused. Use the definition
    /// that still stands when deciding which tables depend on a resource.
    fn standing_dataset(
        self: &Arc<Self>,
        app: &Arc<App>,
        name: &TableReference,
    ) -> Option<Arc<Dataset>> {
        app.datasets
            .iter()
            .rev()
            .filter(|ds| Dataset::parse_table_reference(&ds.name).is_ok_and(|n| n == *name))
            .find_map(|ds| self.dataset_from_spicepod(app, ds).ok().map(Arc::new))
    }

    /// Unloads the datasets of `app` that embed with one of `models`.
    /// [`Self::apply_dataset_diff`] loads again the ones that are valid in the new app.
    pub(crate) async fn unload_datasets_using_embeddings(
        self: &Arc<Self>,
        app: &Arc<App>,
        models: &HashSet<String>,
    ) {
        if models.is_empty() {
            return;
        }
        for declaration in &app.datasets {
            let Ok(name) = Dataset::parse_table_reference(&declaration.name) else {
                continue;
            };
            let ds = match self.dataset_loads.standing(&name) {
                Some(standing) => self.standing_dataset(&standing, &name),
                None => self
                    .dataset_from_spicepod(app, declaration)
                    .ok()
                    .map(Arc::new),
            };
            let Some(ds) = ds else {
                continue;
            };
            if !uses_embedding_model(&ds, models) {
                continue;
            }
            // `file_create` discards the stored rows when the dataset loads again.
            if ds.is_file_accelerated()
                && ds.acceleration.as_ref().is_some_and(|acceleration| {
                    acceleration.mode != crate::component::dataset::acceleration::Mode::FileCreate
                })
            {
                tracing::warn!(
                    "Dataset {} keeps the embeddings that its file acceleration stored with the previous configuration of its embedding model. A row is embedded with the new configuration only when a refresh writes it again.",
                    ds.name
                );
            }
            if self.df.table_exists(&ds.name) {
                self.dataset_loads.mark_changing(&ds.name);
                self.status
                    .update_dataset(&ds.name, status::ComponentStatus::Refreshing);
                Arc::clone(self)
                    .remove_dataset(
                        ds.name.clone(),
                        ds.acceleration.as_ref(),
                        CacheInvalidation::Reload,
                    )
                    .await;
            }
        }
    }

    /// Returns the datasets this diff loads, reloads or removes: the views that read
    /// them hold the tables they planned against, or failed to find one.
    pub(crate) async fn apply_dataset_diff(
        self: Arc<Self>,
        current_app: &Arc<App>,
        new_app: &Arc<App>,
    ) -> HashSet<ResolvedTableReference> {
        let valid_datasets = Arc::clone(&self).get_valid_datasets(new_app, LogErrors(true));

        self.refuse_invalid_datasets(new_app, &valid_datasets).await;
        let mut existing_datasets: HashMap<_, _> = Arc::clone(&self)
            .get_valid_datasets(current_app, LogErrors(false))
            .into_iter()
            .map(|ds| (ds.name.clone(), ds))
            .collect();
        // Use the same declaration for initialization and registration, in
        // Spicepod order, even when two spellings parse to the same name.
        let requested: indexmap::IndexMap<_, _> = valid_datasets
            .into_iter()
            .map(|ds| (ds.name.clone(), ds))
            .collect();
        // Compare declarations before substituting the last accepted definitions.
        // A refused edit stays in the installed app until the user corrects it.
        let edits: Vec<_> = requested
            .values()
            .filter(|ds| existing_datasets.get(&ds.name) != Some(*ds))
            .map(Arc::clone)
            .collect();

        // A load of a configuration this diff replaces or removes may still be
        // retrying, and its first successful attempt would register that
        // configuration over the one the Spicepod now declares (#1458). Stop it
        // before anything below initializes the new configuration's accelerator
        // or registers it. A dataset whose load was still retrying never
        // registered, so its new configuration is loaded below like an added
        // dataset's, retrying until its source answers, rather than updated once.
        //
        // A snapshot reader still waiting for its first publication is such a
        // load: superseding it drops its bootstrap, so the source table it may
        // have registered meanwhile is replaced below rather than kept serving
        // the replaced configuration. Its runtime task has then ended, and only
        // its registry entry is left to remove.
        let removed_datasets = current_app
            .datasets
            .iter()
            .filter(|ds| !new_app.datasets.iter().any(|d| d.name == ds.name))
            .filter_map(|ds| Dataset::parse_table_reference(&ds.name).ok())
            .collect::<Vec<_>>();
        let mut still_loading = HashSet::new();
        // Cancelling a parent's retry can wake its entire load chain.
        // Stop a reader being removed before releasing that chain.
        for name in removed_datasets
            .iter()
            .chain(edits.iter().map(|ds| &ds.name))
        {
            if self.dataset_loads.supersede(name).await {
                still_loading.insert(name.clone());
            }
            self.cancel_snapshot_bootstrap(name).await;
        }

        // Before any dataset below loads, so one added in a removed dataset's
        // place may register other rate-control settings on its origin.
        for name in &removed_datasets {
            self.http_rate_control_registry.release_dataset(name).await;
        }

        // An edit can be refused during accelerator initialization. Resolve
        // the edits before walking dependencies: a refused parent must not
        // recreate a child's `file_create` acceleration, and a refused child
        // may still have to follow a parent replaced by this same apply.
        let mut init_results = self.initialize_datasets_accelerators(&edits).await;
        let changed_embeddings = crate::init::embedding::changed_embeddings(current_app, new_app);
        let mut changed_datasets = Vec::new();
        let mut dependents = Vec::with_capacity(new_app.datasets.len());
        let mut retained = HashSet::new();
        let mut seen = HashSet::new();
        for declaration in &new_app.datasets {
            let Ok(name) = Dataset::parse_table_reference(&declaration.name) else {
                continue;
            };
            // Different spellings can resolve to the same SQL name.
            if !seen.insert(name.clone()) {
                continue;
            }
            let standing = self.dataset_loads.standing(&name);
            if let Some(app) = &standing {
                // A correction replaces a registration even when the refused
                // declaration could not be built. A never-loaded table still
                // needs the background load path.
                if let Some(previous) = self.standing_dataset(app, &name) {
                    existing_datasets.insert(name.clone(), previous);
                    if !self.df.awaits_first_use(&name).await && !self.df.table_exists(&name) {
                        still_loading.insert(name.clone());
                    }
                } else {
                    existing_datasets.remove(&name);
                }
            }
            let init = init_results.get(&name);
            let refused = matches!(init, Some(Err(err)) if !retries_initialization(err));
            if refused && (!existing_datasets.contains_key(&name) || !self.df.table_exists(&name)) {
                self.accelerator_engine_registry
                    .dataset_will_not_open(&name)
                    .await;
            }
            let (ds, edited) = if let Some(ds) = requested.get(&name)
                && !refused
                && (init.is_some() || standing.is_none())
            {
                (Arc::clone(ds), init.is_some())
            } else {
                if refused || (standing.is_none() && existing_datasets.contains_key(&name)) {
                    self.dataset_loads.stands(
                        &name,
                        current_app,
                        matches!(init, Some(Err(Error::PermanentDatasetFailure { .. }))),
                    );
                }
                let Some(previous) = existing_datasets.get(&name) else {
                    continue;
                };
                retained.insert(name);
                (Arc::clone(previous), false)
            };
            if edited || uses_embedding_model(&ds, &changed_embeddings) {
                changed_datasets.push(Arc::clone(&ds));
            }
            dependents.push(ds);
        }
        let datasets_to_apply = with_localpod_dependents(changed_datasets, &dependents);
        let parents: HashSet<_> = datasets_to_apply
            .iter()
            .filter_map(|ds| localpod_parent(ds))
            .collect();
        let mut previous_tables = HashMap::new();
        let mut reloaded: HashSet<ResolvedTableReference> = removed_datasets
            .iter()
            .cloned()
            .map(resolve_table_reference)
            .collect();

        // Added datasets are loaded on spawned tasks rather than awaited inline:
        // `load_dataset` retries a transient failure with unbounded Fibonacci
        // backoff, and `apply_app` holds `apply_app_lock` across this whole
        // function, so awaiting one unreachable source parks this apply and every
        // apply queued behind it until the process restarts. A dataset that cannot
        // load lands in an error state reported through `status`; a transient
        // failure keeps retrying inside its own spawned task, while a permanent one
        // is re-attempted only when the dataset's configuration, or an embedding model
        // it uses, changes — any other identically-configured dataset is filtered out of
        // `datasets_to_apply` above, so a later apply schedules no fresh load for it.
        // Tracked in #13098.
        //
        // Built here and spawned below so a localpod dataset can be chained behind
        // the dataset it reads from, exactly as `load_datasets` does at startup:
        // `LocalPodConnector::read_provider` raises `InvalidTableName` when its
        // parent is not registered yet, and that is classified permanent, so a
        // child racing its parent would fail for good rather than retry.
        let mut added_futures: HashMap<
            ResolvedTableReference,
            Pin<Box<dyn Future<Output = ()> + Send>>,
        > = HashMap::new();
        // Keyed by parent so several localpod datasets reading from one newly added
        // dataset all chain behind the same load, rather than the first one
        // consuming it and the rest racing it.
        let mut localpod_by_parent: LocalpodLoadsByParent = HashMap::new();

        for name in &removed_datasets {
            self.dataset_loads.replaced(name);
            // Unloading one whose installed definition is invalid does not.
            self.df.revoke_reload_claim(name);
        }
        for ds in &datasets_to_apply {
            let name = resolve_table_reference(ds.name.clone());
            if parents.contains(&name) && self.df.table_exists(&ds.name) {
                previous_tables
                    .insert(name.clone(), self.df.capture_table_instance(&ds.name).await);
            }
            // A retained child needs its own bootstrap, never the refused
            // edit's. Wait for the parent's turn before initializing it:
            // even an edit that passes initialization may leave the old
            // table serving if the new connector cannot be built.
            if retained.contains(&ds.name) || !init_results.contains_key(&ds.name) {
                let waiting = if let Some(parent) = localpod_parent(ds)
                    && !uses_embedding_model(ds, &changed_embeddings)
                    && let Some(previous) = previous_tables.get(&parent)
                    && self.df.table_instance_is_current(previous).await
                {
                    if !added_futures.contains_key(&parent)
                        && !is_queued_localpod(&localpod_by_parent, &parent)
                    {
                        continue;
                    }
                    self.status
                        .dataset_read_replica(&ds.name)
                        .is_none()
                        .then(|| (parent, previous.clone()))
                } else {
                    None
                };
                if !init_results.contains_key(&ds.name) {
                    if self.dataset_loads.supersede(&ds.name).await {
                        still_loading.insert(ds.name.clone());
                    }
                    self.cancel_snapshot_bootstrap(&ds.name).await;
                }
                if let Some((parent, previous)) = waiting {
                    // A superseded chain can still own its bootstrap while
                    // its parent is retrying, even after cancellation.
                    if still_loading.contains(&ds.name) {
                        self.df.revoke_accelerator_bootstrap(&ds.name);
                    }
                    // A retrying parent still serves the old registration.
                    // Keep its child serving too, and defer initialization
                    // (which can recreate its files) until the swap.
                    reloaded.insert(name);
                    localpod_by_parent.entry(parent).or_default().push((
                        Arc::clone(ds),
                        self.df.awaiting_accelerator_reinitialization(&ds.name),
                        LocalpodRegistration::AwaitParent(previous),
                    ));
                    continue;
                }
                init_results.extend(
                    self.initialize_datasets_accelerators(std::slice::from_ref(ds))
                        .await,
                );
            }
            reloaded.insert(name);
            // A refused definition leaves the dataset as it was.
            if let Some(Err(err)) = init_results.get(&ds.name)
                && !retries_initialization(err)
            {
                if !retained.contains(&ds.name) {
                    self.dataset_loads.stands(
                        &ds.name,
                        current_app,
                        matches!(err, Error::PermanentDatasetFailure { .. }),
                    );
                }
            } else {
                // Rebinding a child replaces its table, but its definition
                // must still stand for later parent and writer changes.
                if !retained.contains(&ds.name) {
                    self.dataset_loads.replaced(&ds.name);
                }
                // An accelerated definition already has, by taking its generation.
                self.df.revoke_reload_claim(&ds.name);
            }
            let bootstrap_status = match init_results.get(&ds.name) {
                Some(Ok(status)) => status.clone(),
                // Initialization already reported the error. Transient failures
                // retry for replacements as well as new datasets; keep a serving
                // registration until the replacement can initialize.
                Some(Err(err)) => {
                    if !retries_initialization(err) {
                        if !existing_datasets.contains_key(&ds.name)
                            || !self.df.table_exists(&ds.name)
                        {
                            self.accelerator_engine_registry
                                .dataset_will_not_open(&ds.name)
                                .await;
                        }
                        continue;
                    }
                    // A failed check returns before the generation lock that revokes the
                    // superseded load's bootstrap, and that load may be asleep in backoff.
                    if retrying_state_location(err) && still_loading.contains(&ds.name) {
                        self.df.revoke_accelerator_bootstrap(&ds.name);
                    }
                    self.df.awaiting_accelerator_reinitialization(&ds.name)
                }
                None => {
                    tracing::error!("Dataset {} missing from initialization results", ds.name);
                    continue;
                }
            };

            if existing_datasets.contains_key(&ds.name)
                && !still_loading.contains(&ds.name)
                && !bootstrap_status.needs_reinitialization()
            {
                // A `localpod` dataset whose parent this same diff adds — or queues, deeper in
                // a chain — cannot bind to it until that parent is registered, so it is
                // unloaded here and queued behind the parent's load below, exactly like a
                // newly added child.
                if let Some(parent) = localpod_parent(ds)
                    && self.status.dataset_read_replica(&ds.name).is_none()
                    && (added_futures.contains_key(&parent)
                        || is_queued_localpod(&localpod_by_parent, &parent))
                {
                    // A plan or result cached over the table being unloaded must not
                    // answer once the chain below registers its replacement;
                    // `remove_dataset` discards both, after the deregistration. An
                    // accelerated dataset's initial refresh invalidates again on
                    // completion; a pass-through one has only this.
                    if !Arc::clone(&self)
                        .remove_dataset_with_bootstrap(
                            ds.name.clone(),
                            ds.acceleration.as_ref(),
                            CacheInvalidation::Reload,
                            &bootstrap_status,
                        )
                        .await
                    {
                        continue;
                    }
                    self.status
                        .update_dataset(&ds.name, status::ComponentStatus::Initializing);
                    localpod_by_parent.entry(parent).or_default().push((
                        Arc::clone(ds),
                        bootstrap_status,
                        LocalpodRegistration::New,
                    ));
                    continue;
                }

                // The dataset now reads snapshots whose engine is not known yet — it moved
                // to `file_format: snapshot`, or to another snapshot location — so there is
                // no acceleration to swap in. Unload it, and load it again once its load
                // has read the snapshots' metadata.
                if ds.is_pending_snapshot_source() {
                    self.df.clear_cached_plans().await;
                    self.invalidate_cached_results_for(&ds.name).await;
                    let current_acceleration = existing_datasets
                        .get(&ds.name)
                        .and_then(|current| current.acceleration.clone());
                    if !Arc::clone(&self)
                        .remove_dataset_with_bootstrap(
                            ds.name.clone(),
                            current_acceleration.as_ref(),
                            CacheInvalidation::Reload,
                            &bootstrap_status,
                        )
                        .await
                    {
                        continue;
                    }
                    self.status
                        .update_dataset(&ds.name, status::ComponentStatus::Initializing);
                    let runtime = Arc::clone(&self);
                    let ds_clone = Arc::clone(ds);
                    let load_semaphore = Arc::clone(&self.dataset_load_semaphore);
                    let load = self.dataset_loads.begin(&ds.name, stored_signal(ds));
                    added_futures.insert(
                        resolve_table_reference(ds.name.clone()),
                        Box::pin(async move {
                            runtime
                                .load_dataset(ds_clone, bootstrap_status, load_semaphore, load)
                                .await;
                        }),
                    );
                    continue;
                }

                if !bootstrap_status.is_pending() {
                    if let Some(bootstrap_status) = Arc::clone(&self)
                        .update_dataset_with_bootstrap(Arc::clone(ds), bootstrap_status)
                        .await
                    {
                        let runtime = Arc::clone(&self);
                        let ds_clone = Arc::clone(ds);
                        let load_semaphore = Arc::clone(&self.dataset_load_semaphore);
                        let load = self.dataset_loads.begin(&ds.name, stored_signal(ds));
                        added_futures.insert(
                            resolve_table_reference(ds.name.clone()),
                            Box::pin(async move {
                                runtime
                                    .load_dataset(ds_clone, bootstrap_status, load_semaphore, load)
                                    .await;
                            }),
                        );
                    }
                    continue;
                }
                // Keep the serving table until the replacement snapshot has been
                // restored and its provider can be registered in place.
            }

            // A snapshot reader keeps serving its table until the replacement snapshot
            // has been restored, including when an earlier replacement was still
            // waiting for its own: the superseded wait never registered anything, so
            // the table is still the one that was serving before either change.
            let pending = bootstrap_status.is_pending();
            // A retried initialization keeps any serving registration until
            // its replacement can initialize in the load task.
            let retrying = bootstrap_status.needs_reinitialization();
            let serving = if still_loading.contains(&ds.name) && !pending && !retrying {
                // A superseded attempt can be dropped after it registered the table
                // and before its load completed. Pending construction also owns
                // storage without a catalog entry.
                if !Arc::clone(&self)
                    .remove_dataset_with_bootstrap(
                        ds.name.clone(),
                        ds.acceleration.as_ref(),
                        CacheInvalidation::Reload,
                        &bootstrap_status,
                    )
                    .await
                {
                    continue;
                }
                false
            } else {
                // A snapshot reader keeps serving its table until the replacement
                // snapshot has been restored (see above).
                self.df.table_exists(&ds.name)
            };
            // The failed initialization's error remains visible while retrying.
            if !retrying {
                self.status.update_dataset(
                    &ds.name,
                    if serving {
                        status::ComponentStatus::Refreshing
                    } else {
                        status::ComponentStatus::Initializing
                    },
                );
            }

            let retains_registration =
                retrying && serving && existing_datasets.contains_key(&ds.name);
            if let Some(parent) = localpod_parent(ds)
                && self.status.dataset_read_replica(&ds.name).is_none()
            {
                localpod_by_parent.entry(parent).or_default().push((
                    Arc::clone(ds),
                    bootstrap_status,
                    if retains_registration {
                        LocalpodRegistration::Retain
                    } else {
                        LocalpodRegistration::New
                    },
                ));
                continue;
            }

            // The runtime's shared semaphore is what keeps these loads inside the
            // `runtime.dataset_load_parallelism` budget.
            let runtime = Arc::clone(&self);
            let ds_clone = Arc::clone(ds);
            let load_semaphore = Arc::clone(&self.dataset_load_semaphore);
            let load = if retains_registration {
                self.dataset_loads
                    .begin_replacing(&ds.name, stored_signal(ds))
            } else {
                self.dataset_loads.begin(&ds.name, stored_signal(ds))
            };
            let load_future: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                runtime
                    .load_dataset(ds_clone, bootstrap_status, load_semaphore, load)
                    .await;
            });
            let load_future = if pending {
                self.track_snapshot_bootstrap(&ds.name, load_future).await
            } else {
                load_future
            };
            added_futures.insert(resolve_table_reference(ds.name.clone()), load_future);
        }

        // Every queued `localpod` dataset loads behind its parent: a load this diff spawns
        // (`added_futures`) or, deeper in a chain, another queued `localpod` dataset. A parent
        // that is unchanged, or that was updated in the loop above, is already registered, so
        // its children start at once. Chains are built from their roots, so a key that is
        // itself queued is reached through its own parent's chain rather than scheduled on
        // its own — ordering the apply set cannot sequence loads that are spawned.
        let mut parents: Vec<ResolvedTableReference> = localpod_by_parent.keys().cloned().collect();
        parents.sort_by_key(|parent| is_queued_localpod(&localpod_by_parent, parent));
        for parent in parents {
            let Some(children) = localpod_by_parent.remove(&parent) else {
                // Already part of a root's chain.
                continue;
            };
            let parent_future = added_futures.remove(&parent);
            let chains: Vec<_> = children
                .into_iter()
                .map(|(ds, bootstrap_status, registration)| {
                    Arc::clone(&self).localpod_load_chain(
                        ds,
                        bootstrap_status,
                        &mut localpod_by_parent,
                        ReplacesRegistration::Yes,
                        registration,
                        None,
                    )
                })
                .collect();
            tokio::spawn(async move {
                if let Some(parent_future) = parent_future {
                    parent_future.await;
                }
                join_all(chains).await;
            });
        }

        for load in added_futures.into_values() {
            tokio::spawn(load);
        }

        // Remove datasets that are no longer in the app
        for ds in &current_app.datasets {
            if !new_app.datasets.iter().any(|d| d.name == ds.name) {
                let ds_name = match Dataset::parse_table_reference(&ds.name) {
                    Ok(ds_name) => ds_name,
                    Err(err) => {
                        tracing::error!(
                            "Unable to unload dataset {}: {err}\nReport a bug to request support: https://github.com/spiceai/spiceai/issues ",
                            ds.name
                        );
                        continue;
                    }
                };
                let ds_acceleration = match ds
                    .acceleration
                    .clone()
                    .map(crate::component::dataset::acceleration::Acceleration::try_from)
                    .transpose()
                {
                    Ok(ds_acceleration) => ds_acceleration,
                    Err(err) => {
                        tracing::error!(
                            "Unable to unload dataset {ds_name}: {err}\nReport a bug to request support: https://github.com/spiceai/spiceai/issues"
                        );
                        if !self.df.table_exists(&ds_name) {
                            self.status
                                .update_dataset(&ds_name, status::ComponentStatus::Disabled);
                        }
                        continue;
                    }
                };

                self.status
                    .update_dataset(&ds_name, status::ComponentStatus::Disabled);
                // A dataset reading snapshots may still be resolving, and must not load
                // after it is removed; one added again reads its snapshots' metadata afresh.
                self.snapshot_sources().forget(&ds_name);
                Arc::clone(&self)
                    .remove_dataset(ds_name, ds_acceleration.as_ref(), CacheInvalidation::Unload)
                    .await;
            }
        }

        reloaded
    }

    /// The load of a queued `localpod` dataset, followed by the loads of the `localpod` datasets
    /// queued behind it, recursively, so a child never binds before its parent registers. Each
    /// dataset's children are taken out of `localpod_by_parent` as its chain is built, so a
    /// `localpod` cycle — which can never load — is built once and ends.
    ///
    /// When `loaded` is given, each dataset in the chain gets a token in it,
    /// cancelled as soon as that dataset's own load ends, however it ends, and
    /// before the datasets reading from it load: a view over one `localpod`
    /// dataset must not wait for a sibling that keeps failing.
    fn localpod_load_chain(
        self: Arc<Self>,
        ds: Arc<Dataset>,
        bootstrap_status: AcceleratorBootstrap,
        localpod_by_parent: &mut LocalpodLoadsByParent,
        replaces_registration: ReplacesRegistration,
        registration: LocalpodRegistration,
        mut loaded: Option<&mut HashMap<ResolvedTableReference, CancellationToken>>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let resolved = resolve_table_reference(ds.name.clone());
        let children: Vec<_> = localpod_by_parent
            .remove(&resolved)
            .unwrap_or_default()
            .into_iter()
            .map(|(child, child_status, child_registration)| {
                Arc::clone(&self).localpod_load_chain(
                    child,
                    child_status,
                    localpod_by_parent,
                    replaces_registration,
                    child_registration,
                    loaded.as_deref_mut(),
                )
            })
            .collect();
        let done = loaded.map(|loaded| loaded.entry(resolved).or_default().clone());
        let load_semaphore = Arc::clone(&self.dataset_load_semaphore);
        // Registered now rather than once the parent has loaded, so a Spicepod
        // change can supersede the load while it waits.
        let load = if matches!(registration, LocalpodRegistration::New) {
            self.dataset_loads.begin(&ds.name, stored_signal(&ds))
        } else {
            self.dataset_loads
                .begin_replacing(&ds.name, stored_signal(&ds))
        };
        Box::pin(async move {
            let name = ds.name.clone();
            let attempted = {
                let _done = done.map(CancellationToken::drop_guard);
                if let LocalpodRegistration::AwaitParent(previous) = registration
                    && (load.is_superseded()
                        || !self.df.table_exists(&TableReference::parse_str(ds.path()))
                        || self.df.table_instance_is_current(&previous).await)
                {
                    drop(load);
                    drop(bootstrap_status);
                    // A cancelled swap can leave the reader serving or remove
                    // it. Let the apply finish before starting a new child so
                    // it binds to the surviving table or reports a missing
                    // parent. No load attempt or semaphore permit is held.
                    if !children.is_empty() {
                        drop(self.apply_app_lock.lock().await);
                    }
                    false
                } else {
                    Arc::clone(&self)
                        .load_dataset(ds, bootstrap_status, load_semaphore, load)
                        .await;
                    true
                }
            };
            // The registration this dataset reads through has just been replaced, so mark its
            // results-cache clock again, as `update_dataset` does after its swap: a result read
            // from the previous registration after the mark above must not be stored as fresh.
            // For a dataset new to this apply the mark is a no-op; at startup there is no previous
            // registration, so it is skipped.
            if attempted && replaces_registration == ReplacesRegistration::Yes {
                self.invalidate_cached_results_for(&name).await;
            }
            join_all(children).await;
        })
    }

    /// Initialize datasets configured with accelerators before registering the datasets.
    /// This ensures that the required resources for acceleration are available before registration,
    /// which is important for acceleration federation for some acceleration engines (e.g. `SQLite`).
    /// Returns a `HashMap` mapping each dataset name to its initialization result, which contains
    /// the `BootstrapStatus` on success or an error on failure.
    pub(super) async fn initialize_datasets_accelerators(
        &self,
        datasets: &[Arc<Dataset>],
    ) -> HashMap<TableReference, Result<AcceleratorBootstrap>> {
        self.initialize_accelerators(datasets, None).await
    }

    /// Initializes the accelerators of `datasets`, under `claim` if one is given, which
    /// is then of the only dataset ([`DataFusion::claim_for_reload`]).
    async fn initialize_accelerators(
        &self,
        datasets: &[Arc<Dataset>],
        claim: Option<&AcceleratorBootstrap>,
    ) -> HashMap<TableReference, Result<AcceleratorBootstrap>> {
        use data_accelerator_api::StoredReplicaTableError;

        let spaced_tracer = Arc::clone(&self.spaced_tracer);

        let init_futures = datasets.iter().map(|ds| {
            let ds = Arc::clone(ds);
            let spaced_tracer = Arc::clone(&spaced_tracer);
            let status = Arc::clone(&self.status);
            let accelerator_engine_registry = Arc::clone(&self.accelerator_engine_registry);
            let df = Arc::clone(&self.df);

            async move {
                // Before anything is initialized, dropped, or replaced: `init`
                // below is where a `mode: file_create` accelerator is dropped,
                // and the refusals this checks exist to stop exactly that
                // happening to a dataset that cannot afford it.
                if let Err(err) = preflight_dataset(&ds, df.role(), &status, &spaced_tracer) {
                    return (ds.name.clone(), Err(err));
                }

                // Non-accelerated datasets or disabled acceleration are always successfully initialized
                if ds.acceleration.as_ref().is_none_or(|acc| !acc.enabled) {
                    return (ds.name.clone(), Ok(BootstrapStatus::None.into()));
                }

                let Some(acceleration_settings) = &ds.acceleration else {
                    unreachable!("acceleration is Some and enabled");
                };

                let accelerator = match accelerator_engine_registry
                    .get_accelerator_engine(acceleration_settings.engine)
                    .await
                    .context(AcceleratorEngineNotAvailableSnafu {
                        name: acceleration_settings.engine.to_string(),
                    }) {
                    Ok(accelerator) => accelerator,
                    Err(err) => {
                        let ds_name = &ds.name;
                        status.update_dataset(
                            ds_name,
                            status::ComponentStatus::error_with_message(err.to_string()),
                        );
                        metrics::datasets::LOAD_ERROR.add(1, &[]);
                        warn_spaced!(spaced_tracer, "{} {err}", ds_name.table());
                        return (ds.name.clone(), Err(err));
                    }
                };

                // A copy's load retries catalog and table arrival. Initializing
                // here would run writer bootstrap before those retries start.
                match self.stored_replica_table(&ds).await {
                    Ok(data_accelerator_api::StoredReplicaTable::NotReplicated) => {}
                    Ok(
                        data_accelerator_api::StoredReplicaTable::Present {
                            recorded_address, ..
                        }
                        | data_accelerator_api::StoredReplicaTable::NotArrived {
                            recorded_address,
                            ..
                        }
                        | data_accelerator_api::StoredReplicaTable::AwaitingInitialLoad {
                            recorded_address,
                            ..
                        },
                    ) => {
                        status.set_dataset_read_replica(&ds.name, recorded_address, None);
                        return (ds.name.clone(), Ok(BootstrapStatus::None.into()));
                    }
                    // A writer still needs its full bootstrap when the check recovers.
                    Err(source @ StoredReplicaTableError::StateLocationCheck { .. }) => {
                        metrics::datasets::LOAD_ERROR.add(1, &[]);
                        return (
                            ds.name.clone(),
                            Err(self.report_replica_load_error(&ds, source)),
                        );
                    }
                    // The dataset load repeats this check and reports the failure.
                    Err(source) => {
                        tracing::debug!(
                            "Skipping acceleration bootstrap for dataset '{}': {source}",
                            ds.name
                        );
                        return (ds.name.clone(), Ok(BootstrapStatus::None.into()));
                    }
                }

                let initialized = match claim {
                    Some(claim) => {
                        df.initialize_claimed_accelerator(Arc::clone(&ds), accelerator, claim)
                            .await
                    }
                    None => {
                        df.initialize_accelerator(Arc::clone(&ds), accelerator)
                            .await
                    }
                };
                match initialized.map_err(|error| match error {
                    crate::datafusion::Error::AcceleratorInitialization { source } => {
                        Error::AcceleratorInitializationFailed {
                            name: acceleration_settings.engine.to_string(),
                            source,
                        }
                    }
                    error => Error::UnableToCreateAcceleratedTable {
                        dataset: ds.name.clone(),
                        source: Box::new(error),
                    },
                }) {
                    Ok(bootstrap_status) => (ds.name.clone(), Ok(bootstrap_status)),
                    Err(err) if claim.is_some_and(AcceleratorBootstrap::is_revoked) => {
                        (ds.name.clone(), Err(err))
                    }
                    Err(err) => {
                        let ds_name = &ds.name;
                        status.update_dataset(
                            ds_name,
                            status::ComponentStatus::error_with_message(err.to_string()),
                        );
                        metrics::datasets::LOAD_ERROR.add(1, &[]);
                        warn_spaced!(spaced_tracer, "{} {err}", ds_name.table());
                        (ds.name.clone(), Err(err))
                    }
                }
            }
        });

        let results = join_all(init_futures).await;
        let init_results: HashMap<TableReference, Result<AcceleratorBootstrap>> =
            results.into_iter().collect();

        init_results
    }

    /// The bootstrap `ds` loads with after its accelerator failed to initialize with
    /// `err`, when its load task retries the initialization with capped backoff:
    /// the acceleration's object store was unreachable, and loads once it is back.
    /// `None` when the failure is final, such as a configuration error.
    fn retried_initialization(&self, ds: &Dataset, err: &Error) -> Option<AcceleratorBootstrap> {
        retries_initialization(err).then(|| self.df.awaiting_accelerator_reinitialization(&ds.name))
    }

    pub(crate) async fn get_initialized_datasets(
        self: Arc<Self>,
        app: &Arc<App>,
        log_errors: LogErrors,
    ) -> Vec<Arc<Dataset>> {
        let valid_datasets = Arc::clone(&self).get_valid_datasets(app, log_errors);
        futures::stream::iter(valid_datasets)
            .filter_map(|ds| async move {
                match (ds.is_accelerated(), ds.is_accelerator_initialized().await) {
                    (true, true) | (false, _) => Some(Arc::clone(&ds)),
                    (true, false) => {
                        if log_errors.0 {
                            metrics::datasets::LOAD_ERROR.add(1, &[]);
                            tracing::error!(
                                dataset = &ds.name.to_string(),
                                "Dataset is accelerated but the accelerator failed to initialize."
                            );
                        }
                        None
                    }
                }
            })
            .collect()
            .await
    }
}

pub struct RegisterDatasetContext {
    data_connector: Arc<dyn DataConnector>,
    federated_read_table: FederatedTable,
    source: String,
    accelerated_table: Option<crate::datafusion::PreparedAcceleratedTable>,
    bootstrap_status: AcceleratorBootstrap,
}

/// Wait for the accelerated table a hot reload just recreated to complete its
/// first refresh, so the in-place swap does not register a table that has not
/// loaded yet.
///
/// The wait is bounded because `apply_app` holds `apply_app_lock` across it, and
/// one shape never delivers a completion at all: a `refresh_mode: changes` stream
/// that never produces a ready envelope, since the completion is recorded only
/// when one is applied.
///
/// A refresh that finished before this call is not that shape. The waiter is
/// level-triggered and satisfied by a completion recorded before it was taken, and
/// `initial_load_completed` — stored before the completion is recorded — is read
/// both before the bound and after it, so a load that lands either side of the
/// wait resolves as success instead of discarding a table that is loaded.
///
/// On a cluster scheduler no refresh runs locally, so the table's completion
/// signal is closed when it is built and the waiter resolves at once rather than
/// spending the bound.
///
/// Returns `Ok(())` when the table loaded (or the runtime is shutting down).
///
/// When the table is still unloaded once there is nothing left to wait for,
/// drops the in-place swap in favour of a full reload:
/// - [`Error::HotReloadRefreshFailed`] for a terminal refresh failure (or the
///   new table being dropped before its first refresh), so an immediate load
///   failure is not reported as a timeout.
/// - [`Error::HotReloadRefreshTimedOut`] when the bound expires with no
///   completion.
///
/// Waiting out the rest of the bound on a table nobody can refresh only delays
/// the same verdict.
async fn await_hot_reload_initial_refresh(
    dataset_name: &TableReference,
    initial_load_completed: &(dyn Fn() -> bool + Sync),
    completion: RefreshCompletionWaiter,
    shutdown_token: &tokio_util::sync::CancellationToken,
    timeout: Duration,
) -> Result<()> {
    if initial_load_completed() {
        return Ok(());
    }

    let mut wait_outcome = None;
    tokio::select! {
        // A `RefreshCompletionWaiter` for any completion is satisfied by a
        // *successful* refresh that finished before this wait began, so the
        // load cannot be missed by arriving here late. An abandoned wait or a
        // terminal failure falls through to the flag re-check below rather
        // than returning: no successful load is coming, but a load that
        // landed before the recorders went still counts.
        outcome = completion.wait() => {
            if outcome.is_answered() {
                return Ok(());
            }
            wait_outcome = Some(outcome);
        },
        () = shutdown_token.cancelled() => return Ok(()),
        () = tokio::time::sleep(timeout) => {}
    }

    // The bound is a backstop, not the verdict: the flag is stored before the
    // completion is recorded, so a load that finished as the bound expired
    // leaves a table that must not be discarded.
    if initial_load_completed() {
        return Ok(());
    }

    // A terminal failure (or abandoned wait) ended immediately — do not claim
    // the bound expired.
    if matches!(
        wait_outcome,
        Some(RefreshCompletionOutcome::TerminalFailure | RefreshCompletionOutcome::Abandoned)
    ) {
        return HotReloadRefreshFailedSnafu {
            dataset: dataset_name.clone(),
        }
        .fail();
    }

    HotReloadRefreshTimedOutSnafu {
        dataset: dataset_name.clone(),
        timeout_secs: timeout.as_secs(),
    }
    .fail()
}

/// What a Cayenne dataset with a primary key keeps of a key it sees again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyRule<'a> {
    /// The newest version by this `time_column`, the later arrival on a tie.
    NewestByTime(&'a str),
    /// The version that arrived last.
    LastArrival,
    /// Each source change, applied in order.
    ChangeOrder,
}

/// The rule a Cayenne dataset with a declared primary key applies to a repeated
/// key; `None` for another engine or a dataset without one.
fn cayenne_key_rule<'a>(
    ds: &'a Dataset,
    acceleration: &Acceleration,
    refresh_mode: RefreshMode,
) -> Option<KeyRule<'a>> {
    let key = acceleration
        .primary_key
        .as_ref()
        .filter(|_| acceleration.engine == Engine::Cayenne)?;
    Some(key_rule(
        acceleration,
        key,
        ds.time_column.as_deref(),
        refresh_mode,
    ))
}

/// The rule `acceleration`, keyed on `key`, applies to a repeated key; see
/// `Acceleration::orders_versions_by_time`.
fn key_rule<'a>(
    acceleration: &Acceleration,
    key: &datafusion_table_providers::util::column_reference::ColumnReference,
    time_column: Option<&'a str>,
    refresh_mode: RefreshMode,
) -> KeyRule<'a> {
    if refresh_mode == RefreshMode::Changes {
        return KeyRule::ChangeOrder;
    }
    match time_column {
        Some(time_column)
            if acceleration.orders_versions_by_time(Some(time_column), refresh_mode)
                && !key.iter().any(|column| column == time_column) =>
        {
            KeyRule::NewestByTime(time_column)
        }
        _ => KeyRule::LastArrival,
    }
}

/// The line a Cayenne dataset with a primary key logs at load, stating the rule it
/// keeps one row per key by (#14576).
fn key_rule_line(
    dataset_name: &str,
    key: &datafusion_table_providers::util::column_reference::ColumnReference,
    rule: KeyRule<'_>,
) -> String {
    match rule {
        KeyRule::NewestByTime(time_column) => format!(
            "Dataset '{dataset_name}' keeps one row per '{key}': the newest by '{time_column}', or the version that arrived last when times are equal."
        ),
        KeyRule::LastArrival => format!(
            "Dataset '{dataset_name}' keeps one row per '{key}': the version that arrived last, which can differ between refreshes; set `time_column` for a reproducible result."
        ),
        KeyRule::ChangeOrder => format!(
            "Dataset '{dataset_name}' keeps one row per '{key}', applying each source change in order."
        ),
    }
}

/// The `on_conflict` upsert value `options` stand for, as a Spicepod spells it.
fn upsert_name(
    options: &datafusion_table_providers::util::constraints::UpsertOptions,
) -> &'static str {
    if options.last_write_wins {
        "upsert_dedup_by_row_id"
    } else if options.remove_duplicates {
        "upsert_dedup"
    } else {
        "upsert"
    }
}

/// The warning for a Cayenne dataset that sets `on_conflict`, which it no longer
/// reads, naming any change in which version of a key it keeps; `rule` is `None`
/// when the dataset declares no primary key.
fn cayenne_on_conflict_warning(
    dataset_name: &str,
    acceleration: &Acceleration,
    rule: Option<KeyRule<'_>>,
) -> String {
    use crate::component::dataset::acceleration::OnConflictBehavior;
    let kept = match rule {
        Some(KeyRule::NewestByTime(time_column)) => format!("the newest by '{time_column}'"),
        _ => "the last to arrive".to_string(),
    };
    let change = match (acceleration.on_conflict.values().next(), rule) {
        (Some(OnConflictBehavior::Drop), Some(KeyRule::NewestByTime(_) | KeyRule::LastArrival)) => {
            format!("; `drop` kept the first version of a key, and now {kept} is kept.")
        }
        (Some(OnConflictBehavior::Upsert(options)), Some(KeyRule::NewestByTime(_))) => format!(
            "; `{}` did not order a key's versions by time, and now {kept} is kept.",
            upsert_name(options)
        ),
        _ => ".".to_string(),
    };
    format!(
        "Dataset '{dataset_name}' sets `acceleration.on_conflict`, which Cayenne no longer uses{change} Remove `on_conflict`. See: https://spiceai.org/docs/features/data-acceleration/constraints"
    )
}

/// Warning for an append that keeps the newest version of each key by `time_column`
/// but has no `refresh_append_overlap` and reads by time, so it never re-reads a late row.
fn newest_by_time_without_overlap_warning(dataset_name: &str, time_column: &str) -> String {
    format!(
        "Dataset '{dataset_name}' keeps the newest version of each key by '{time_column}', but without `refresh_append_overlap` an append never re-reads late rows, so a late update is not loaded. Set `refresh_append_overlap` to how late rows can arrive. See: https://spiceai.org/docs/features/data-acceleration/constraints"
    )
}

fn replica_dataset_load_error_message(
    dataset: &str,
    source: &data_accelerator_api::StoredReplicaTableError,
) -> String {
    match source {
        data_accelerator_api::StoredReplicaTableError::StateLocationCheck { source } => {
            source.to_string()
        }
        data_accelerator_api::StoredReplicaTableError::Storage { source } => format!(
            "Failed to load dataset '{dataset}' (cayenne) from its state location. Check that `runtime.state.location` is correct and accessible. See {RUNTIME_STATE_DOCS}. Cause: {source}"
        ),
        data_accelerator_api::StoredReplicaTableError::Unsupported => {
            format!("Failed to load dataset '{dataset}' (cayenne): {source}")
        }
    }
}

/// Whether `err` is a load that failed because the state location's startup check has not
/// passed yet.
fn retrying_state_location(err: &Error) -> bool {
    matches!(
        err,
        Error::StoredReplicaTable {
            source: data_accelerator_api::StoredReplicaTableError::StateLocationCheck { .. },
            ..
        }
    )
}

/// Waits until `writes` turns `true`, but no longer than `at_most`: the instance that
/// writes an acceleration can also drop it, which hands nothing over.
async fn writes_or_elapsed(mut writes: tokio::sync::watch::Receiver<bool>, at_most: Duration) {
    tokio::select! {
        Ok(_) = writes.wait_for(|writes| *writes) => {}
        () = tokio::time::sleep(at_most) => {}
    }
}

/// Whether `err` is a `mode: file_create` that waits for this instance to write the
/// acceleration, because another instance writes it.
fn awaits_writer(err: &Error) -> bool {
    std::iter::successors(Some(err as &dyn std::error::Error), |error| error.source()).any(
        |error| {
            error
                .downcast_ref::<data_accelerator_api::RecreateAwaitsWriter>()
                .is_some()
        },
    )
}

/// Whether a dataset whose accelerator failed to initialize with `err` retries the
/// initialization: the failure is an object store request a retry can clear, such
/// as `runtime.state.location` being unreachable at startup, a `mode: file_create`
/// while another instance writes the acceleration, or a read waiting
/// for reconciliation of a write whose outcome is unknown. The latter retries
/// initialization, never the original write.
pub(super) fn retries_initialization(err: &Error) -> bool {
    if retrying_state_location(err) || awaits_writer(err) {
        return true;
    }
    matches!(err, Error::AcceleratorInitializationFailed { .. })
        && (runtime_acceleration::is_transient_object_store_failure(err)
            || std::iter::successors(Some(err as &dyn std::error::Error), |error| error.source())
                .any(|error| {
                    error
                        .downcast_ref::<util::retry_strategy::StateRecoveryError>()
                        .is_some()
                }))
}

/// Returns `true` when a dataset load failure cannot be cleared by retrying it.
///
/// `load_dataset` retries with unbounded backoff and only short-circuits on
/// [`Error::PermanentDatasetFailure`], so a failure that is a pure function of
/// the Spicepod configuration would otherwise be retried for the life of the
/// process — rebuilding the table provider, and re-running its side effects,
/// on every attempt. Reading the source already classifies its failures this
/// way through `DataConnectorError::is_retriable`; this covers the
/// configuration errors raised on the rest of the load path.
///
/// Everything else stays retriable, so a source that is merely unreachable or
/// an accelerator that is momentarily unavailable still recovers on its own.
pub(crate) fn is_permanent_dataset_failure(err: &Error) -> bool {
    match err {
        // The Spicepod names a connector this build cannot provide.
        Error::UnknownDataConnector { .. }
        | Error::OdbcNotInstalled
        | Error::DataConnectorNotInBuild { .. }
        // Dataset-level settings that contradict each other.
        | Error::FullTextSearchRequiresAcceleration { .. }
        | Error::SidecarColdTier { .. }
        | Error::AcceleratedWriteBackWithoutReplication { .. }
        | Error::AccelerationWriteModeWithChanges { .. }
        | Error::PkConflictDetectionDisabled { .. }
        // Durable write-back configurations that would acknowledge a write the
        // dataset cannot then deliver.
        | Error::DurableWriteBackWithRetention { .. }
        | Error::DurableWriteBackRecreatingMode { .. }
        | Error::DurableWriteBackCompositePrimaryKey { .. }
        | Error::DurableWriteBackUndeclaredPrimaryKey { .. }
        | Error::DurableWriteBackPrerequisitesUnmet { .. }
        | Error::DurableWriteBackUnsupportedBySource { .. } => true,
        // Connector creation boxes its error, so recover the type the way the
        // catalog load path does before asking it to classify itself.
        Error::UnableToInitializeDataConnector { source } => {
            is_permanent_dataset_source(source.as_ref())
        }
        // Registration carries the accelerated-table configuration errors, and
        // so does building the table that replaces a registered one.
        Error::UnableToAttachDataConnector { source, .. }
        | Error::UnableToCreateAcceleratedTable { source, .. } => !source.is_retriable(),
        _ => false,
    }
}

/// Returns `true` when a boxed connector-construction error is a configuration
/// error that no retry can clear.
///
/// Construction has two failure sources that box into the same variant, and
/// only one of them is a [`dataconnector::DataConnectorError`]. Parameter
/// validation runs *before* the connector is created — `ConnectorParamsBuilder`
/// rejects an out-of-vocabulary `one_of` value or a missing required parameter
/// — so it raises [`runtime_parameters::Error`] instead. Classifying on the
/// `DataConnectorError` downcast alone therefore reads a plain Spicepod typo as
/// transient and retries it for the life of the process. See #12416.
///
/// The `runtime_parameters` variant is matched by name rather than accepting
/// any error of that type, so a future retriable variant does not silently
/// inherit "permanent" from this arm.
fn is_permanent_dataset_source(source: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    if let Some(err) = source.downcast_ref::<dataconnector::DataConnectorError>() {
        return !err.is_retriable();
    }
    // An unresolved `${ store:key }` in `params:` (see
    // `runtime_secrets::try_get_params_with_secrets`) is permanent unless a
    // store errored; retrying a key that is simply absent would loop forever.
    if let Some(err) = source.downcast_ref::<runtime_secrets::UnresolvedSecretsError>() {
        return !err.is_retriable();
    }
    matches!(
        source.downcast_ref::<runtime_parameters::Error>(),
        Some(runtime_parameters::Error::InvalidConfigurationNoSource { .. })
    )
}

/// Every retention setting a dataset can carry, for the durable write-back gate.
///
/// Deliberately wider than what would actually prune: the retention worker needs
/// more than any one of these (see `RetentionBuilder`), but a dataset that asks
/// for retention at all is refused rather than one that happened to ask
/// completely enough for the worker to start. `retention_check_interval` counts
/// too — on its own it prunes nothing, but it is a retention setting on a
/// dataset that must not have one, and silently ignoring it would leave the user
/// believing retention is configured.
fn configured_retention_setting(acceleration: &Acceleration) -> Option<String> {
    if acceleration.retention_period.is_some() {
        Some("acceleration.retention_period".to_string())
    } else if acceleration.retention_sql.is_some() {
        Some("acceleration.retention_sql".to_string())
    } else if acceleration.retention_check_interval.is_some() {
        Some("acceleration.retention_check_interval".to_string())
    } else if acceleration.retention_check_enabled {
        Some("acceleration.retention_check_enabled".to_string())
    } else {
        None
    }
}

/// The fix the conflict-detection refusal offers: set the canonical
/// `cayenne_pk_conflict_detection` to `auto`, which takes precedence over the
/// unprefixed spelling, and drop that spelling, which parameter validation
/// warns is ignored.
fn pk_conflict_detection_advice(acceleration: &Acceleration) -> String {
    if acceleration.params.contains_key("pk_conflict_detection") {
        "Set 'cayenne_pk_conflict_detection' to 'auto', its default, and remove 'pk_conflict_detection'.".to_string()
    } else {
        "Set 'cayenne_pk_conflict_detection' to 'auto', its default.".to_string()
    }
}

/// A way a dataset rewrites a key it already stores, which Cayenne can do
/// correctly only with its primary-key check on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyedWrites {
    /// `write_mode: write_back`: the check also records each committed write
    /// for delivery to the source.
    WriteBack,
    /// `refresh_mode: changes`: the source's changes replace stored rows.
    Changes,
    /// Writes land only in the accelerator: `write_mode: acceleration`, or a
    /// `sink` source.
    AcceleratorWrites,
}

impl KeyedWrites {
    fn consequence(self) -> &'static str {
        match self {
            Self::WriteBack => {
                "this dataset uses 'acceleration.write_mode: write_back', which records each committed write for delivery from that check, so every write would be acknowledged and never reach the source"
            }
            Self::Changes => {
                "this dataset applies its source's changes ('refresh_mode: changes'), so a change to an existing key would add a second row for that key instead of replacing it"
            }
            Self::AcceleratorWrites => {
                "this dataset keeps its writes in the accelerator ('acceleration.write_mode: acceleration', or a 'sink' source), so a write to an existing key would add a second row for that key instead of replacing it"
            }
        }
    }
}

/// The conflict-detection parameter to refuse, and the keyed writes it would
/// break, for an acceleration whose refresh mode resolves to `refresh_mode` and
/// whose writes are routed as `write_mode` (`select_accelerated_write_mode`, so a
/// dataset that cannot be written is judged by its refresh alone).
///
/// With the check off, a staged upsert neither supersedes the stored row for
/// its key nor records the key for write-back delivery, so every configuration
/// that rewrites a stored key would keep duplicate rows or drop writes. The
/// refusal is decided from the configuration alone, without the source's
/// constraints: a key can come from those as well as from `primary_key`, and
/// they are only known once the source is reachable. A full or append refresh
/// is not refused; how those behave under `none` is tracked in #14883.
fn pk_conflict_detection_refusal(
    acceleration: &Acceleration,
    refresh_mode: RefreshMode,
    write_mode: crate::datafusion::AcceleratedWriteMode,
) -> Option<(&'static str, KeyedWrites)> {
    use crate::datafusion::AcceleratedWriteMode;
    let param = data_accelerator_api::cayenne_pk_conflict_detection_disabled_by(acceleration)?;
    let writes = match (write_mode, refresh_mode) {
        (AcceleratedWriteMode::WriteBack, _) => KeyedWrites::WriteBack,
        (_, RefreshMode::Changes) => KeyedWrites::Changes,
        (AcceleratedWriteMode::AcceleratorOnly, _) => KeyedWrites::AcceleratorWrites,
        (AcceleratedWriteMode::WriteThrough, _) => return None,
    };
    Some((param, writes))
}

/// Refuse a dataset whose configuration cannot be made to work, reporting the
/// refusal once.
///
/// Every lifecycle entry calls this BEFORE it initializes, drops, replaces, or
/// mutates accelerator state, because some of these refusals exist precisely to
/// stop that state being destroyed: a durable-write-back dataset on
/// `mode: file_create` has its accelerator — and the markers recording what the
/// source still owes — dropped by `DataAccelerator::init`, so a refusal that
/// arrives afterwards reports a loss it was supposed to prevent.
///
/// The decision itself is [`validate_dataset`], which touches nothing.
fn preflight_dataset(
    ds: &Arc<Dataset>,
    role: crate::config::Role,
    status: &status::RuntimeStatus,
    spaced_tracer: &Arc<util::tracers::SpacedTracer>,
) -> Result<()> {
    let checked = validate_dataset(ds).and_then(|()| {
        match sidecar_cold_tier_setting(ds).filter(|_| role == crate::config::Role::Sidecar) {
            Some(setting) => Err(SidecarColdTierSnafu {
                dataset_name: ds.name.to_string(),
                setting,
            }
            .build()),
            None => Ok(()),
        }
    });
    let Err(err) = checked else {
        return Ok(());
    };
    // Everything `validate_dataset` raises is a pure function of the Spicepod, so
    // retrying cannot change the answer.
    Err(refuse_permanently(ds, status, spaced_tracer, &err))
}

/// The key that rate-limits `dataset`'s retriable load-failure lines on the
/// runtime's shared `SpacedTracer`.
///
/// It is per dataset, so one dataset's failure cannot hide another's. It also
/// differs from the dataset-name key of the connector and accelerator failure
/// lines, so a load failure does not hide those lines for the same dataset.
fn load_failure_log_key(dataset: &TableReference) -> String {
    format!("load failure: {dataset}")
}

/// The key that rate-limits the line reporting that `dataset`'s configuration
/// was refused (`refusal`) on the runtime's shared `SpacedTracer`.
///
/// A refused configuration is not retried, and its line is the one place its
/// cause is reported: the answer to an OpenTelemetry export the dataset cannot
/// store points there. So only the same refusal of the same dataset, already
/// logged within the interval, holds the line back: not another dataset with
/// the same table name, nor a retriable failure of this one. The dataset is
/// named as SQL quotes it, as its line names it, since `app.events` and
/// `"app.events"` are two datasets that display alike.
fn refusal_log_key(dataset: &TableReference, refusal: &str) -> String {
    format!("refused: {}: {refusal}", dataset.to_quoted_string())
}

/// Whether `err`, ending a dataset's load retries, means the dataset will not
/// open in this process: its configuration was refused or its load failed for
/// good. Not when the runtime shut down, the configuration was replaced, or
/// the load stopped for any other reason that a later load can undo.
fn gives_up_on_dataset(err: &Error) -> bool {
    matches!(
        err,
        Error::PermanentDatasetFailure { .. } | Error::AcceleratorInitializationFailed { .. }
    )
}

/// Report a refusal and return it as permanent.
///
/// A refusal a retry cannot change must not go back through `load_dataset`'s retry
/// loop: that rebuilds the connector on every attempt for the life of the process
/// and leaves the dataset stuck in `Initializing`, with only a periodic log line to
/// show for it.
///
/// The log is keyed on the dataset rather than one shared slot, because a caller
/// runs this once per dataset inside `initialize_datasets_accelerators`' fan-out —
/// a shared key would let the first refusal of a startup suppress every other
/// dataset's for the tracer's whole interval, leaving them refused with no line
/// naming them.
fn refuse_permanently(
    ds: &Arc<Dataset>,
    status: &status::RuntimeStatus,
    spaced_tracer: &Arc<util::tracers::SpacedTracer>,
    err: &Error,
) -> Error {
    let ds_name = &ds.name;
    status.update_dataset(
        ds_name,
        status::ComponentStatus::error_with_message(err.to_string()),
    );
    ds.runtime.dataset_loads.refuse(ds_name);
    metrics::datasets::LOAD_ERROR.add(1, &[]);
    error_spaced!(
        spaced_tracer,
        key = refusal_log_key(ds_name, &err.to_string()),
        "Refusing to load dataset {}. {err}",
        ds_name.to_quoted_string()
    );

    PermanentDatasetFailureSnafu {
        dataset: ds_name.clone(),
        reason: err.to_string(),
    }
    .build()
}

/// The setting that keeps `ds`'s data or search index on object storage. A
/// sidecar serves the memory (hot) and local-disk (warm) tiers; the cluster it
/// reads from also serves the object-storage (cold) tier, so on a sidecar such
/// a setting is refused rather than given a tier the sidecar does not hold.
fn sidecar_cold_tier_setting(ds: &Dataset) -> Option<&'static str> {
    if let Some(acceleration) = ds.acceleration.as_ref().filter(|a| a.enabled) {
        if acceleration.cayenne_datalake_location().is_some() {
            return Some("cayenne_datalake_location");
        }
        // A local path, or a `file://` URL, keeps data on the sidecar's disk.
        if acceleration
            .params
            .get("cayenne_file_path")
            .is_some_and(|path| path.contains("://") && !path.trim_start().starts_with("file://"))
        {
            return Some("cayenne_file_path");
        }
        if acceleration.params.contains_key("cayenne_s3_zone_ids") {
            return Some("cayenne_s3_zone_ids");
        }
    }
    ds.vectors
        .as_ref()
        .is_some_and(|vectors| vectors.enabled && vectors.engine.as_deref() == Some("s3_vectors"))
        .then_some("vectors.engine: s3_vectors")
}

fn validate_dataset(ds: &Arc<Dataset>) -> Result<()> {
    if ds.has_full_text_column() && !ds.is_accelerated() {
        return Err(FullTextSearchRequiresAccelerationSnafu {
            dataset_name: ds.name.to_string(),
        }
        .build());
    }

    // Write-back settings on a disabled acceleration are inert: nothing is
    // accelerated, so no write is acknowledged for delivery.
    let Some(acceleration) = ds.acceleration.as_ref().filter(|a| a.enabled) else {
        return Ok(());
    };

    // `write_mode: write_back` selects the write-back path on its own, but only a
    // configuration that resolves to DURABLE write-back records markers and runs a
    // delivery worker. One that asks for write-back without them has no path to the
    // source: it would load and then refuse every write.
    if let Some(missing) = acceleration.unmet_durable_write_back_prerequisites() {
        return Err(DurableWriteBackPrerequisitesUnmetSnafu {
            dataset_name: ds.name.to_string(),
            connector: ds.source().to_string(),
            missing: missing.join(", "),
        }
        .build());
    }

    // Durable write-back holds each committed row in the accelerator until it
    // reaches the source, so it cannot tolerate a configuration that removes a row
    // or discards the accelerator: the marker recording what the source still owes
    // goes with it, and no later pass can deliver a value nothing holds.
    if acceleration.resolves_to_durable_write_back() {
        let dataset_name = ds.name.to_string();
        let connector = ds.source().to_string();

        // Retention deletes accelerator rows on a schedule and marks nothing, so
        // it can prune a row that was acknowledged to the writer and not yet
        // delivered.
        if let Some(retention_setting) = configured_retention_setting(acceleration) {
            return Err(DurableWriteBackWithRetentionSnafu {
                dataset_name,
                connector,
                retention_setting,
            }
            .build());
        }

        // The same loss in bulk. `mode: file` is the only mode that keeps the
        // accelerator across a restart without recreating it: `memory` holds
        // nothing across one, `file_create` recreates on every load, and
        // `file_update` recreates whenever the source schema changes incompatibly
        // — durable write-back always refreshes, so that recreate is live. A
        // recreate drops the table, and `drop_table` is the one place
        // `cayenne_pending_write_back` rows are deleted.
        if acceleration.mode != Mode::File {
            return Err(DurableWriteBackRecreatingModeSnafu {
                dataset_name,
                connector,
                mode: acceleration.mode.to_string(),
            }
            .build());
        }

        // The delivery worker keys each committed row on a SINGLE primary-key
        // column: it builds a `pk IN (...)` filter, which a composite key has no
        // shape for and an absent one has nothing to fill. Either way the dataset
        // would accept writes, mark them, and never deliver one — so both are
        // refused here, over the key the Spicepod DECLARES. Schema inference can
        // supply or widen a key, but it runs after this point, so a key it
        // produced could only be judged once the dataset had already been
        // accepted; requiring the declaration is what makes the answer knowable
        // before anything is acknowledged.
        match acceleration.durable_write_back_primary_key() {
            DurableWriteBackKey::Single(_) => {}
            DurableWriteBackKey::Undeclared => {
                return Err(DurableWriteBackUndeclaredPrimaryKeySnafu {
                    dataset_name,
                    connector,
                }
                .build());
            }
            DurableWriteBackKey::Composite(columns) => {
                return Err(DurableWriteBackCompositePrimaryKeySnafu {
                    dataset_name,
                    connector,
                    primary_key: columns.join(", "),
                    pk_columns: columns.len(),
                }
                .build());
            }
        }
    }

    Ok(())
}

/// The error for a `from:` naming a connector this build does not register: the closest
/// registered name plus the full list, so the message names a fix.
///
/// ODBC and `ScyllaDB` are the exceptions. They are real connectors that this build may simply
/// not have been compiled with, so they get the build instruction for their feature instead of
/// a "did you mean" over the connectors that happen to be present.
async fn unknown_data_connector(source: &str) -> Error {
    if source == ODBC_DATACONNECTOR {
        return OdbcNotInstalledSnafu.build();
    }

    if source == SCYLLADB_DATACONNECTOR {
        return DataConnectorNotInBuildSnafu {
            data_connector: source,
            feature: SCYLLADB_FEATURE,
        }
        .build();
    }

    UnknownDataConnectorSnafu {
        data_connector: source,
        suggestion: dataconnector::suggest_connector(source).await,
        available: dataconnector::registered_connector_names().await,
    }
    .build()
}

/// The message logged when an accelerated dataset with data on disk waits for its
/// source before serving, because of `reason` (see
/// `Runtime::waits_for_source_reason`).
fn waits_for_source_message(dataset: &TableReference, reason: &str) -> String {
    format!(
        "Dataset '{dataset}' waits for its source before serving because it uses {reason}. See: https://spiceai.org/docs/features/data-acceleration/data-refresh"
    )
}

/// The status message of a dataset that failed to load: for a file-accelerated
/// dataset that waits for its source, it says the dataset is not served and why.
fn load_failure_status(ds: &Dataset, cause: &str) -> String {
    match Runtime::not_served_reason(ds) {
        Some(reason) => not_served_status(&reason, cause),
        None => cause.to_string(),
    }
}

fn not_served_status(reason: &str, cause: &str) -> String {
    format!("Not served: waits for its source because it uses {reason}. Cause: {cause}")
}

/// Whether a dataset's `drasi:` block is live.
fn is_drasi_forwarding(drasi: &spicepod::drasi::Drasi) -> bool {
    drasi.forwarding == spicepod::drasi::DrasiForwarding::Enabled
}

/// A dataset's pending load, as startup queues it before spawning.
type PendingDatasetLoad = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The registration to keep while a queued `localpod` dataset initializes.
enum LocalpodRegistration {
    New,
    Retain,
    /// The child still reads this table. A parent load can end without
    /// replacing it, for example when a later edit cancels the load.
    AwaitParent(TableInstance),
}

type LocalpodLoadsByParent = HashMap<
    ResolvedTableReference,
    Vec<(Arc<Dataset>, AcceleratorBootstrap, LocalpodRegistration)>,
>;

/// Whether a `localpod` load chain runs over registrations a spicepod apply is replacing, whose
/// cached results must be invalidated once each dataset reloads, or at startup, where nothing was
/// registered before.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplacesRegistration {
    Yes,
    No,
}

/// Whether `ds`, or a `localpod` dataset queued anywhere below it, is still waiting for a
/// snapshot's first publication, so its chain must not hold up component startup.
fn localpod_chain_pending(
    ds: &Dataset,
    bootstrap_status: &AcceleratorBootstrap,
    localpod_by_parent: &LocalpodLoadsByParent,
) -> bool {
    bootstrap_status.is_pending()
        || localpod_by_parent
            .get(&resolve_table_reference(ds.name.clone()))
            .is_some_and(|children| {
                children.iter().any(|(child, child_status, _)| {
                    localpod_chain_pending(child, child_status, localpod_by_parent)
                })
            })
}

/// `ds` and every `localpod` dataset queued anywhere below it.
fn localpod_chain(
    ds: &Dataset,
    localpod_by_parent: &LocalpodLoadsByParent,
) -> Vec<ResolvedTableReference> {
    let name = resolve_table_reference(ds.name.clone());
    let below: Vec<_> = localpod_by_parent
        .get(&name)
        .into_iter()
        .flatten()
        .flat_map(|(child, _, _)| localpod_chain(child, localpod_by_parent))
        .collect();
    std::iter::once(name).chain(below).collect()
}

/// The dataset a `localpod` dataset reads through, resolved as the query engine resolves it (so
/// `parent`, `public.parent`, and `spice.public.parent` name one dataset), or `None` for any
/// other connector.
fn localpod_parent(ds: &Dataset) -> Option<ResolvedTableReference> {
    (ds.source() == LOCALPOD_DATACONNECTOR)
        .then(|| resolve_table_reference(TableReference::parse_str(ds.path())))
}

/// Whether `ds` answers its queries from the table its `localpod` parent has registered. One
/// with an acceleration reads its own, and one with search columns also has an index over the
/// table it was registered with.
fn reads_its_parents_table(ds: &Dataset) -> bool {
    localpod_parent(ds).is_some()
        && !ds.is_accelerated()
        && !ds.has_embeddings()
        && !ds.has_full_text_column()
}

/// Whether `name` is a `localpod` dataset queued in `localpod_by_parent`. A queued dataset
/// registers nothing until its chain runs, so a `localpod` dataset reading through it must queue
/// behind it too.
fn is_queued_localpod(
    localpod_by_parent: &LocalpodLoadsByParent,
    name: &ResolvedTableReference,
) -> bool {
    localpod_by_parent
        .values()
        .flatten()
        .any(|(ds, _, _)| resolve_table_reference(ds.name.clone()) == *name)
}

/// Whether `ds` embeds a column with one of `models`.
fn uses_embedding_model(ds: &Dataset, models: &HashSet<String>) -> bool {
    ds.embeddings
        .iter()
        .map(|e| &e.model)
        .chain(
            ds.columns
                .iter()
                .flat_map(|c| c.embeddings.iter().map(|e| &e.model)),
        )
        .any(|model| models.contains(model))
}

/// Extends the datasets a spicepod apply reloads with every `localpod` dataset that reads
/// through one of them, transitively, and orders the result so each `localpod` dataset follows
/// its parent.
///
/// A `localpod` dataset binds to the table its parent has registered at the moment it loads:
/// it reads through that provider and hands its refreshes to that table's refresh task. A parent
/// reloaded onto a new table therefore leaves an unchanged child on the retired one, answering
/// rows the parent no longer has and keeping the retired refresh task alive (#3288). Reloading
/// the child after its parent binds it to the parent's new table.
fn with_localpod_dependents(
    mut reloading: Vec<Arc<Dataset>>,
    all: &[Arc<Dataset>],
) -> Vec<Arc<Dataset>> {
    let mut reloading_names: HashSet<ResolvedTableReference> = reloading
        .iter()
        .map(|ds| resolve_table_reference(ds.name.clone()))
        .collect();

    // A child of a reloading child reloads too, so iterate to a fixpoint. Each pass adds at
    // least one dataset or stops, so it runs at most `all.len()` times.
    let mut added = true;
    while added {
        added = false;
        for ds in all {
            if !reloading_names.contains(&resolve_table_reference(ds.name.clone()))
                && localpod_parent(ds).is_some_and(|parent| reloading_names.contains(&parent))
            {
                reloading_names.insert(resolve_table_reference(ds.name.clone()));
                reloading.push(Arc::clone(ds));
                added = true;
            }
        }
    }

    // Parents first: a child binds to whatever its parent has registered when it reloads. The
    // walk up is bounded so a `localpod` cycle, which can never load, cannot spin here.
    let by_name: HashMap<ResolvedTableReference, &Arc<Dataset>> = all
        .iter()
        .map(|ds| (resolve_table_reference(ds.name.clone()), ds))
        .collect();
    let depth = |ds: &Arc<Dataset>| {
        let mut depth = 0;
        let mut current = ds;
        while let Some(parent) = localpod_parent(current)
            && reloading_names.contains(&parent)
            && depth < all.len()
            && let Some(parent_dataset) = by_name.get(&parent)
        {
            depth += 1;
            current = parent_dataset;
        }
        depth
    };
    reloading.sort_by_cached_key(depth);
    reloading
}

/// The datasets [`Runtime::reload_on_writer_changes`] tries again.
type KeptTables = HashMap<TableReference, Kept>;

struct Kept {
    at: tokio::time::Instant,
    /// The table left registered because it could not be replaced, if one was.
    served: Option<TableInstance>,
    /// How to load it if none was.
    unloaded: Option<Unloaded>,
    /// Who writes its acceleration, as of before the reload that failed: a
    /// change that makes it worth another try ends the wait.
    role: Option<data_accelerator_api::WriterRole>,
}

impl Kept {
    fn after(delay: Duration, served: Option<TableInstance>, unloaded: Option<Unloaded>) -> Self {
        Self {
            at: tokio::time::Instant::now() + delay,
            served,
            unloaded,
            role: None,
        }
    }

    /// Resolves once this instance writes the acceleration again, or the engine
    /// asks for it to be reopened. Its state can be read then.
    async fn can_reopen(&self) {
        let Some(mut role) = self.role.clone() else {
            return std::future::pending().await;
        };
        loop {
            let changed = tokio::select! {
                changed = role.writes.changed() => changed.map(|()| *role.writes.borrow_and_update()),
                changed = role.reopens.changed() => changed.map(|()| true),
            };
            match changed {
                Ok(true) => return,
                Ok(false) => {}
                Err(_) => return std::future::pending().await,
            }
        }
    }
}

/// How soon a reload put off for a Spicepod change being applied is tried again.
const SPICEPOD_CHANGE_RETRY: Duration = Duration::from_secs(1);

/// The first table in `kept` whose time comes or that can be reopened before
/// that ([`Kept::can_reopen`]), taken out of it. Waits forever when `kept` is
/// empty. Dropped before then, it leaves `kept` as it was.
async fn next_kept_table(kept: &mut KeptTables) -> (TableReference, Kept) {
    let next = kept
        .iter()
        .map(|(name, kept)| async move {
            tokio::select! {
                () = tokio::time::sleep_until(kept.at) => {}
                () = kept.can_reopen() => {}
            }
            name.clone()
        })
        .collect::<futures::stream::FuturesUnordered<_>>()
        .next()
        .await;
    if let Some(name) = next
        && let Some(kept) = kept.remove(&name)
    {
        return (name, kept);
    }
    std::future::pending().await
}

/// What queries of a dataset get while it cannot be reopened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueriesUntilReopen {
    /// The rows its table last loaded, or an error while that table cannot
    /// confirm them at the state location.
    MayBeStale,
    /// An error: no table is registered, its table has not loaded, or a write could
    /// not learn whether it committed, so the table refuses work until it is replaced.
    Refused,
}

/// Why a dataset whose shared acceleration has to be opened again, for a change
/// of writer, has not reopened, and what its `queries` get meanwhile.
fn dataset_reopen_warning(
    dataset_name: &TableReference,
    queries: QueriesUntilReopen,
    cause: &Error,
) -> String {
    let impact = match queries {
        QueriesUntilReopen::MayBeStale => {
            "its queries may return stale rows, or fail while the state location does not respond"
        }
        QueriesUntilReopen::Refused => "its queries fail until it reopens",
    };
    format!(
        "Failed to reopen dataset '{dataset_name}', so {impact}. Its refresh is paused until it reopens. Spice retries every {} seconds. Cause: {}. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
        WRITER_ROLE_RELOAD_RETRY.as_secs(),
        cause.to_string().trim_end_matches('.'),
    )
}

/// Why a dataset reloads, which decides whether its replacement can be built
/// while the table it replaces keeps serving queries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReloadCause {
    /// Its configuration changed.
    Configuration,
    /// Another instance took writing its shared acceleration over, or this one
    /// did: the same committed state, opened in the other role.
    WriterChanged,
    /// The source of a table registered without it can be read again, with the schema
    /// its acceleration holds: the same committed state, opened with the source.
    SourceRecovered,
}

impl ReloadCause {
    /// Whether the reload reopens the committed state the registered table serves.
    fn reopens(self) -> bool {
        match self {
            Self::Configuration => false,
            Self::WriterChanged | Self::SourceRecovered => true,
        }
    }
}

/// How a hot reload ended.
enum HotReload {
    /// Something else, such as a Spicepod change, holds the registered table's
    /// permit, so that table stays.
    PutOff,
    /// The replacement is registered, and has completed its initial load if `loaded`.
    Replaced { loaded: bool },
    /// The table it was to replace is no longer the registered one, so it
    /// registered nothing.
    Superseded,
    /// The source of a [`ReloadCause::SourceRecovered`] reload did not hold up, so it
    /// changed nothing.
    Abandoned,
}

/// Whether a dataset that could not be reopened was loaded again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoadedAgain {
    /// It was, or no longer has to be.
    Done,
    /// A task is loading it, and then moves the datasets that read its table.
    Loading,
    /// Its full reload ended with nothing registered, during a Spicepod change that may
    /// load it, remove it or be refused.
    Unloaded {
        /// Whether its acceleration was still to be recreated.
        recreate: bool,
    },
    /// Something else is changing it, or its table could not be unregistered yet.
    PutOff,
}

/// What to load a dataset with that a reload left with nothing registered.
#[derive(Clone, Copy)]
struct Unloaded {
    /// [`DatasetLoads::replacements`] when the reload began.
    replacements: u64,
    /// Whether its acceleration was still to be recreated.
    recreate: bool,
}

/// How to load a dataset that a reload could not update.
enum LoadAgain {
    /// Over the table registered for it, if one still is.
    Over(AcceleratorBootstrap),
    /// With a full reload ([`Runtime::full_reload`]).
    Anew {
        connector: Arc<dyn DataConnector>,
        recreate: bool,
    },
    /// Not at all: a [`ReloadCause::SourceRecovered`] reload changed nothing, and the
    /// table it was to replace asks again.
    Abandoned,
}

#[cfg(test)]
mod tests {
    /// A load holds an export back only while it may register a table that stores the
    /// export's signal; a table that takes no writes stores none.
    #[test]
    fn a_load_stores_a_signal_only_into_a_table_that_takes_writes() {
        use crate::component::dataset::DatasetSpec;
        use crate::otlp_datasets::OtlpSignal;
        use runtime_component::access::AccessMode;
        let spec = |from: &str, access: AccessMode| {
            let mut spec = DatasetSpec::new(from, datafusion::common::TableReference::bare("d"));
            spec.access = access;
            spec
        };
        let cases = [
            (
                "otlp:traces",
                AccessMode::ReadWrite,
                Some(OtlpSignal::Traces),
            ),
            (
                "otlp:logs",
                AccessMode::ReadWriteCreate,
                Some(OtlpSignal::Logs),
            ),
            (
                "otlp:metrics",
                AccessMode::ReadWrite,
                Some(OtlpSignal::Metrics),
            ),
            ("otlp:traces", AccessMode::Read, None),
            ("sink", AccessMode::ReadWrite, None),
            ("postgres:orders", AccessMode::ReadWrite, None),
        ];
        for (from, access, expected) in cases {
            assert_eq!(
                super::stored_signal(&spec(from, access)),
                expected,
                "{from} with {access:?}"
            );
        }
    }

    #[test]
    fn the_waits_for_source_message_names_the_dataset_and_its_configuration() {
        assert_eq!(
            super::waits_for_source_message(
                &datafusion::common::TableReference::bare("orders"),
                "`refresh_mode: changes`"
            ),
            "Dataset 'orders' waits for its source before serving because it uses `refresh_mode: changes`. See: https://spiceai.org/docs/features/data-acceleration/data-refresh"
        );
    }

    #[test]
    fn the_not_served_status_says_why_and_keeps_the_cause() {
        assert_eq!(
            super::not_served_status("`refresh_mode: changes`", "connection refused"),
            "Not served: waits for its source because it uses `refresh_mode: changes`. Cause: connection refused"
        );
    }

    use super::*;

    #[test]
    fn replica_storage_load_error_explains_how_to_check_the_state_location() {
        let error = data_accelerator_api::StoredReplicaTableError::Storage {
            source: "permission denied".into(),
        };
        assert_eq!(
            replica_dataset_load_error_message("orders", &error),
            "Failed to load dataset 'orders' (cayenne) from its state location. Check that `runtime.state.location` is correct and accessible. See https://spiceai.org/docs/reference/spicepod/runtime#runtimestate. Cause: permission denied"
        );
    }

    #[test]
    fn initialization_retries_pending_recovery_but_never_an_untyped_ambiguous_write() {
        let pending = Error::AcceleratorInitializationFailed {
            name: "cayenne".to_string(),
            source: Box::new(cayenne::CatalogError::StateRecoveryPending {
                source: util::retry_strategy::StateRecoveryError::Pending {
                    message: "reading committed state back".to_string(),
                },
            }),
        };
        assert!(retries_initialization(&pending));
        let ambiguous = Error::AcceleratorInitializationFailed {
            name: "cayenne".to_string(),
            source: "The outcome of this change is unknown; check before retrying".into(),
        };
        assert!(!retries_initialization(&ambiguous));
    }

    #[tokio::test(start_paused = true)]
    async fn a_wait_for_the_writer_ends_with_the_takeover_or_after_its_limit() {
        const LIMIT: Duration = Duration::from_mins(5);
        let waited = |writes: tokio::sync::watch::Receiver<bool>| async move {
            let started = tokio::time::Instant::now();
            writes_or_elapsed(writes, LIMIT).await;
            started.elapsed()
        };

        let (lease, writes) = tokio::sync::watch::channel(false);
        let takeover = async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            lease.send_replace(true);
        };
        let (until_takeover, ()) = tokio::join!(waited(writes), takeover);
        assert_eq!(until_takeover.as_secs(), 10);

        let (lease, writes) = tokio::sync::watch::channel(false);
        assert_eq!(waited(writes).await.as_secs(), LIMIT.as_secs());
        let writes = lease.subscribe();
        drop(lease);
        assert_eq!(waited(writes).await.as_secs(), LIMIT.as_secs());
    }

    mod key_rule {
        use super::*;
        use datafusion_table_providers::util::column_reference::ColumnReference;

        fn acceleration(engine: &str, on_conflict: Option<&str>) -> Acceleration {
            let mut spicepod = spicepod::acceleration::Acceleration {
                engine: Some(engine.to_string()),
                primary_key: Some("id".to_string()),
                ..Default::default()
            };
            if let Some(value) = on_conflict {
                spicepod.on_conflict.insert(
                    "id".to_string(),
                    serde_json::from_value(serde_json::Value::String(value.to_string()))
                        .expect("an on_conflict value"),
                );
            }
            Acceleration::try_from(spicepod).expect("valid acceleration")
        }

        fn id() -> ColumnReference {
            ColumnReference::new(vec!["id".to_string()])
        }

        #[test]
        fn the_rule_follows_the_time_column_and_refresh_mode() {
            let cayenne = acceleration("cayenne", None);
            for mode in [RefreshMode::Full, RefreshMode::Append] {
                assert_eq!(
                    key_rule(&cayenne, &id(), Some("updated_at"), mode),
                    KeyRule::NewestByTime("updated_at")
                );
                assert_eq!(key_rule(&cayenne, &id(), None, mode), KeyRule::LastArrival);
            }
            assert_eq!(
                key_rule(&cayenne, &id(), Some("updated_at"), RefreshMode::Changes),
                KeyRule::ChangeOrder
            );
            // A key that holds the time column gives every version a key of its own.
            let keyed_on_time = ColumnReference::new(vec!["id".to_string(), "at".to_string()]);
            assert_eq!(
                key_rule(&cayenne, &keyed_on_time, Some("at"), RefreshMode::Full),
                KeyRule::LastArrival
            );
        }

        #[test]
        fn the_load_line_states_the_rule() {
            assert_eq!(
                key_rule_line("events", &id(), KeyRule::NewestByTime("updated_at")),
                "Dataset 'events' keeps one row per 'id': the newest by 'updated_at', or the version that arrived last when times are equal."
            );
            assert_eq!(
                key_rule_line("events", &id(), KeyRule::LastArrival),
                "Dataset 'events' keeps one row per 'id': the version that arrived last, which can differ between refreshes; set `time_column` for a reproducible result."
            );
            assert_eq!(
                key_rule_line("orders", &id(), KeyRule::ChangeOrder),
                "Dataset 'orders' keeps one row per 'id', applying each source change in order."
            );
            let composite = ColumnReference::new(vec!["region".to_string(), "id".to_string()]);
            assert_eq!(
                key_rule_line("orders", &composite, KeyRule::LastArrival),
                "Dataset 'orders' keeps one row per '(id, region)': the version that arrived last, which can differ between refreshes; set `time_column` for a reproducible result."
            );
        }

        #[test]
        fn the_cayenne_warning_names_what_changed() {
            assert_eq!(
                cayenne_on_conflict_warning(
                    "events",
                    &acceleration("cayenne", Some("drop")),
                    Some(KeyRule::NewestByTime("updated_at")),
                ),
                "Dataset 'events' sets `acceleration.on_conflict`, which Cayenne no longer uses; `drop` kept the first version of a key, and now the newest by 'updated_at' is kept. Remove `on_conflict`. See: https://spiceai.org/docs/features/data-acceleration/constraints"
            );
            assert_eq!(
                cayenne_on_conflict_warning(
                    "events",
                    &acceleration("cayenne", Some("drop")),
                    Some(KeyRule::LastArrival),
                ),
                "Dataset 'events' sets `acceleration.on_conflict`, which Cayenne no longer uses; `drop` kept the first version of a key, and now the last to arrive is kept. Remove `on_conflict`. See: https://spiceai.org/docs/features/data-acceleration/constraints"
            );
            assert_eq!(
                cayenne_on_conflict_warning(
                    "events",
                    &acceleration("cayenne", Some("upsert")),
                    Some(KeyRule::NewestByTime("updated_at")),
                ),
                "Dataset 'events' sets `acceleration.on_conflict`, which Cayenne no longer uses; `upsert` did not order a key's versions by time, and now the newest by 'updated_at' is kept. Remove `on_conflict`. See: https://spiceai.org/docs/features/data-acceleration/constraints"
            );
            assert_eq!(
                cayenne_on_conflict_warning(
                    "events",
                    &acceleration("cayenne", Some("upsert")),
                    Some(KeyRule::LastArrival),
                ),
                "Dataset 'events' sets `acceleration.on_conflict`, which Cayenne no longer uses. Remove `on_conflict`. See: https://spiceai.org/docs/features/data-acceleration/constraints"
            );
        }
    }

    #[test]
    fn the_no_overlap_warning_explains_what_is_never_fetched() {
        assert_eq!(
            newest_by_time_without_overlap_warning("events", "updated_at"),
            "Dataset 'events' keeps the newest version of each key by 'updated_at', but without `refresh_append_overlap` an append never re-reads late rows, so a late update is not loaded. Set `refresh_append_overlap` to how late rows can arrive. See: https://spiceai.org/docs/features/data-acceleration/constraints"
        );
    }

    /// Every retention setting has to be recognised, whichever one the dataset
    /// carries: a prune can remove a row that was acknowledged to the writer and
    /// not yet delivered, and nothing else holds that value.
    #[test]
    fn every_retention_setting_is_recognised_as_configured() {
        assert_eq!(configured_retention_setting(&Acceleration::default()), None);

        for (acceleration, expected) in [
            (
                Acceleration {
                    retention_period: Some("1d".to_string()),
                    ..Acceleration::default()
                },
                "acceleration.retention_period",
            ),
            (
                Acceleration {
                    retention_sql: Some("where ts < now()".to_string()),
                    ..Acceleration::default()
                },
                "acceleration.retention_sql",
            ),
            (
                Acceleration {
                    retention_check_interval: Some("1h".to_string()),
                    ..Acceleration::default()
                },
                "acceleration.retention_check_interval",
            ),
            (
                Acceleration {
                    retention_check_enabled: true,
                    ..Acceleration::default()
                },
                "acceleration.retention_check_enabled",
            ),
        ] {
            assert_eq!(
                configured_retention_setting(&acceleration).as_deref(),
                Some(expected),
                "a dataset carrying only {expected} still asks for retention"
            );
        }
    }

    /// A spicepod acceleration that `resolves_to_durable_write_back` accepts, on
    /// the one mode that can hold an undelivered write.
    fn durable_write_back_acceleration() -> spicepod::acceleration::Acceleration {
        spicepod::acceleration::Acceleration {
            enabled: true,
            engine: Some("cayenne".to_string()),
            mode: Some(spicepod::acceleration::Mode::File),
            write_mode: spicepod::acceleration::WriteMode::WriteBack,
            refresh_mode: Some(spicepod::acceleration::RefreshMode::Changes),
            // Declared, single-column: durable write-back has nothing to key a
            // delivery on otherwise, so this is part of the valid shape.
            primary_key: Some("id".to_string()),
            ..Default::default()
        }
    }

    /// A sidecar holds the memory and local-disk tiers only. Each setting that
    /// keeps data or a search index on object storage is named, and a local or
    /// `file://` path, a disabled acceleration, or no tier setting at all is not.
    #[tokio::test]
    async fn a_sidecar_refuses_object_storage_tiers() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let accelerated = |enabled: bool, params: &[(&str, &str)]| {
            dataset_with_acceleration(
                &runtime,
                spicepod::acceleration::Acceleration {
                    enabled,
                    engine: Some("cayenne".to_string()),
                    params: Some(spicepod::param::Params::from_string_map(
                        params
                            .iter()
                            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                            .collect(),
                    )),
                    ..Default::default()
                },
            )
        };
        for (params, enabled, setting) in [
            (
                &[("cayenne_datalake_location", "s3://bucket/prefix")][..],
                true,
                Some("cayenne_datalake_location"),
            ),
            (&[("cayenne_datalake_location", "  ")][..], true, None),
            (
                &[("cayenne_file_path", "s3://bucket--use1-az4--x-s3/")][..],
                true,
                Some("cayenne_file_path"),
            ),
            (
                &[("cayenne_file_path", "/mnt/ephemeral/spice")][..],
                true,
                None,
            ),
            (
                &[("cayenne_file_path", "file:///mnt/ephemeral/spice")][..],
                true,
                None,
            ),
            (
                &[("cayenne_s3_zone_ids", "use1-az4")][..],
                true,
                Some("cayenne_s3_zone_ids"),
            ),
            (
                &[("cayenne_datalake_location", "s3://bucket/prefix")][..],
                false,
                None,
            ),
            (&[][..], true, None),
        ] {
            assert_eq!(
                sidecar_cold_tier_setting(&accelerated(enabled, params)),
                setting,
                "{params:?}, enabled: {enabled}"
            );
        }

        let mut spec = spicepod::component::dataset::Dataset::new("postgres:orders", "orders");
        spec.vectors = Some(spicepod::vector::VectorStore {
            enabled: true,
            engine: Some("s3_vectors".to_string()),
            ..Default::default()
        });
        let app = app::AppBuilder::new("sidecar_tiers")
            .with_dataset(spec.clone())
            .build();
        let vectors = DatasetBuilder::try_from(spec)
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::clone(&runtime))
            .build()
            .expect("valid runtime dataset");
        assert_eq!(
            sidecar_cold_tier_setting(&vectors),
            Some("vectors.engine: s3_vectors")
        );

        assert_eq!(
            SidecarColdTierSnafu {
                dataset_name: "orders",
                setting: "cayenne_datalake_location",
            }
            .build()
            .to_string(),
            "Dataset 'orders' sets `cayenne_datalake_location`, which keeps its data on object \
             storage, but a sidecar serves data only from memory and local disk; the cluster it \
             reads from serves object-storage tiers. Remove `cayenne_datalake_location` from the \
             sidecar's Spicepod, or start Spice without `--role sidecar`."
        );
    }

    fn dataset_with_acceleration(
        runtime: &Arc<crate::Runtime>,
        acceleration: spicepod::acceleration::Acceleration,
    ) -> Arc<Dataset> {
        let mut spec = spicepod::component::dataset::Dataset::new("postgres:orders", "orders");
        spec.acceleration = Some(acceleration);
        let app = app::AppBuilder::new("validate_dataset")
            .with_dataset(spec.clone())
            .build();
        Arc::new(
            DatasetBuilder::try_from(spec)
                .expect("valid dataset builder")
                .with_app(Arc::new(app))
                .with_runtime(Arc::clone(runtime))
                .build()
                .expect("valid runtime dataset"),
        )
    }

    /// Every configuration `validate_dataset` refuses, asserted at the decision
    /// itself rather than at a predicate below it — including the composite-key
    /// branch, whose `> 1` bound has no other cover.
    #[tokio::test]
    async fn validate_dataset_refuses_every_durable_write_back_configuration_that_cannot_deliver() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        assert!(
            validate_dataset(&dataset_with_acceleration(
                &runtime,
                durable_write_back_acceleration()
            ))
            .is_ok(),
            "the supported configuration must load"
        );

        let retention = spicepod::acceleration::Acceleration {
            retention_period: Some("1d".to_string()),
            ..durable_write_back_acceleration()
        };
        assert!(
            matches!(
                validate_dataset(&dataset_with_acceleration(&runtime, retention)),
                Err(Error::DurableWriteBackWithRetention { .. })
            ),
            "retention can prune a row that was acknowledged and not yet delivered"
        );

        for mode in [
            spicepod::acceleration::Mode::Memory,
            spicepod::acceleration::Mode::FileCreate,
            spicepod::acceleration::Mode::FileUpdate,
        ] {
            let named = mode.to_string();
            let acceleration = spicepod::acceleration::Acceleration {
                mode: Some(mode),
                ..durable_write_back_acceleration()
            };
            assert!(
                matches!(
                    validate_dataset(&dataset_with_acceleration(&runtime, acceleration)),
                    Err(Error::DurableWriteBackRecreatingMode { .. })
                ),
                "{named} cannot hold an acknowledged write until it is delivered"
            );
        }

        // Parenthesised: that is the compound-key syntax `ColumnReference` parses.
        // Without them this is one column whose name contains a comma.
        let composite = spicepod::acceleration::Acceleration {
            primary_key: Some("(id, region)".to_string()),
            ..durable_write_back_acceleration()
        };
        assert!(
            matches!(
                validate_dataset(&dataset_with_acceleration(&runtime, composite)),
                Err(Error::DurableWriteBackCompositePrimaryKey { .. })
            ),
            "a composite key cannot be delivered, and would accumulate markers silently"
        );

        // Unset is refused for the same reason, and refused HERE rather than left
        // to inference: inference runs after the dataset is accepted, so a key it
        // supplied could only be judged once writes could already be acknowledged.
        let undeclared = spicepod::acceleration::Acceleration {
            primary_key: None,
            ..durable_write_back_acceleration()
        };
        assert!(
            matches!(
                validate_dataset(&dataset_with_acceleration(&runtime, undeclared)),
                Err(Error::DurableWriteBackUndeclaredPrimaryKey { .. })
            ),
            "an undeclared key leaves the worker nothing to deliver on"
        );

        // A different single column than the fixture's, so this asserts the rule
        // is about arity rather than the name `id`.
        let single = spicepod::acceleration::Acceleration {
            primary_key: Some("region".to_string()),
            ..durable_write_back_acceleration()
        };
        assert!(
            validate_dataset(&dataset_with_acceleration(&runtime, single)).is_ok(),
            "any single-column key is what the worker delivers with"
        );
    }

    /// Every one of these settings is ordinary on an acceleration that does not ask
    /// for write-back at all — retention, a recreating mode and a composite key are
    /// unremarkable there, because nothing depends on the accelerator holding a row
    /// until a delivery carries it away.
    ///
    /// Leaving the regime any *other* way — the engine or `refresh_mode` — still
    /// requests `write_mode: write_back`, which cannot be delivered and is refused
    /// by the prerequisites gate instead. Those doors are
    /// covered by `validate_dataset_refuses_write_back_without_the_durable_prerequisites`.
    #[tokio::test]
    async fn validate_dataset_allows_all_of_them_when_write_back_is_not_requested() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);

        let acceleration = spicepod::acceleration::Acceleration {
            retention_period: Some("1d".to_string()),
            mode: Some(spicepod::acceleration::Mode::FileCreate),
            primary_key: Some("(id, region)".to_string()),
            write_mode: spicepod::acceleration::WriteMode::default(),
            ..durable_write_back_acceleration()
        };

        assert!(
            validate_dataset(&dataset_with_acceleration(&runtime, acceleration)).is_ok(),
            "none of these settings is refusable without write-back"
        );
    }

    /// `write_mode: write_back` without the settings that make it durable used to
    /// load and then refuse every write: the write-back path is selected from
    /// `write_mode` alone, but only a resolving configuration records markers and
    /// runs a delivery worker.
    #[tokio::test]
    async fn validate_dataset_refuses_write_back_without_the_durable_prerequisites() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);

        let acceleration = spicepod::acceleration::Acceleration {
            refresh_mode: Some(spicepod::acceleration::RefreshMode::Full),
            ..durable_write_back_acceleration()
        };
        let named = "acceleration.refresh_mode: changes";
        let err = validate_dataset(&dataset_with_acceleration(&runtime, acceleration))
            .expect_err("write-back without its prerequisites must be refused");
        assert!(
            matches!(err, Error::DurableWriteBackPrerequisitesUnmet { .. }),
            "expected a prerequisites refusal, got: {err}"
        );
        // The message is the user's only account of what to add, so it names
        // the setting rather than saying something is missing.
        assert!(
            err.to_string().contains(named),
            "the refusal must name {named:?}: {err}"
        );

        assert!(
            validate_dataset(&dataset_with_acceleration(
                &runtime,
                durable_write_back_acceleration()
            ))
            .is_ok(),
            "a configuration meeting them all must still load"
        );
    }

    /// Regression test for #14886: Cayenne keeps one row per primary key without
    /// `on_conflict`, and the runtime warns users to remove it, so write-back must
    /// load without it — and still load with it, for Spicepods that still set it.
    #[tokio::test]
    async fn validate_dataset_loads_write_back_with_or_without_on_conflict() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);

        let without = durable_write_back_acceleration();
        assert!(without.on_conflict.is_empty());
        assert!(
            validate_dataset(&dataset_with_acceleration(&runtime, without)).is_ok(),
            "write-back keys on primary_key, not on_conflict"
        );

        let with = spicepod::acceleration::Acceleration {
            on_conflict: HashMap::from([(
                "id".to_string(),
                spicepod::acceleration::OnConflictBehavior::Upsert,
            )]),
            ..durable_write_back_acceleration()
        };
        assert!(
            validate_dataset(&dataset_with_acceleration(&runtime, with)).is_ok(),
            "a leftover on_conflict must not stop the dataset loading"
        );
    }

    /// A disabled acceleration accelerates nothing, so its write-back settings
    /// acknowledge nothing for delivery and are not judged — a configuration
    /// write-back could not deliver is unremarkable there.
    #[tokio::test]
    async fn validate_dataset_ignores_write_back_settings_on_a_disabled_acceleration() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);

        let acceleration = spicepod::acceleration::Acceleration {
            enabled: false,
            retention_period: Some("1d".to_string()),
            mode: Some(spicepod::acceleration::Mode::FileCreate),
            primary_key: Some("(id, region)".to_string()),
            ..durable_write_back_acceleration()
        };

        assert!(
            validate_dataset(&dataset_with_acceleration(&runtime, acceleration)).is_ok(),
            "write-back settings on a disabled acceleration are inert, not refused"
        );
    }

    /// The way out must be a configuration that loads: write-back requires
    /// `refresh_mode: changes`, and `write_mode: acceleration` is refused with it.
    #[test]
    fn the_unsupported_source_rejection_offers_a_write_mode_that_loads() {
        let message = DurableWriteBackUnsupportedBySourceSnafu {
            dataset_name: "orders".to_string(),
            connector: "mysql".to_string(),
        }
        .build()
        .to_string();
        // Write-through loads for a source that takes writes; a read-only
        // source such as MySQL also needs `access: read`, and `access: read`
        // alone does not clear this refusal.
        assert_eq!(
            message,
            "Failed to register dataset orders (mysql): durable write-back needs a source that can apply a delivered row in one atomic step, and the mysql connector cannot yet. Delivering as a separate delete and insert lets the deleted state echo back over CDC, which can silently drop a committed write. Set 'acceleration.write_mode: write_through' to send writes to the source directly instead, and also set 'access: read' if the source does not accept writes. See: https://spiceai.org/docs/reference/spicepod/datasets#acceleration"
        );
    }

    fn acceleration_with_params(
        write_mode: spicepod::acceleration::WriteMode,
        params: &[(&str, &str)],
    ) -> Acceleration {
        Acceleration {
            engine: Engine::Cayenne,
            write_mode,
            primary_key: Some(
                datafusion_table_providers::util::column_reference::ColumnReference::new(vec![
                    "id".to_string(),
                ]),
            ),
            params: params
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            ..Acceleration::default()
        }
    }

    /// Regression test for #14889 and its siblings: `cayenne_pk_conflict_detection:
    /// none` is refused on every dataset that rewrites a stored key, and loads
    /// everywhere else.
    #[test]
    fn pk_conflict_detection_none_is_refused_wherever_a_stored_key_is_rewritten() {
        use spicepod::acceleration::WriteMode;
        let none = [("cayenne_pk_conflict_detection", "none")];
        // (source, writable, configured write mode, resolved refresh mode, refusal)
        for (source, writable, write_mode, refresh_mode, expected) in [
            (
                "postgres",
                true,
                WriteMode::WriteBack,
                RefreshMode::Changes,
                Some(KeyedWrites::WriteBack),
            ),
            (
                "postgres",
                true,
                WriteMode::WriteThrough,
                RefreshMode::Changes,
                Some(KeyedWrites::Changes),
            ),
            (
                "postgres",
                false,
                WriteMode::WriteThrough,
                RefreshMode::Changes,
                Some(KeyedWrites::Changes),
            ),
            (
                "postgres",
                true,
                WriteMode::Acceleration,
                RefreshMode::Full,
                Some(KeyedWrites::AcceleratorWrites),
            ),
            (
                "postgres",
                true,
                WriteMode::Acceleration,
                RefreshMode::Append,
                Some(KeyedWrites::AcceleratorWrites),
            ),
            // A sink source keeps every write in the accelerator, whatever
            // `write_mode` says.
            (
                "sink",
                true,
                WriteMode::WriteThrough,
                RefreshMode::Disabled,
                Some(KeyedWrites::AcceleratorWrites),
            ),
            // A dataset that cannot be written takes no accelerator write, so only
            // its refresh is judged.
            (
                "postgres",
                false,
                WriteMode::Acceleration,
                RefreshMode::Full,
                None,
            ),
            (
                "postgres",
                false,
                WriteMode::WriteBack,
                RefreshMode::Full,
                None,
            ),
            (
                "postgres",
                true,
                WriteMode::WriteThrough,
                RefreshMode::Full,
                None,
            ),
            (
                "postgres",
                true,
                WriteMode::WriteThrough,
                RefreshMode::Append,
                None,
            ),
            (
                "postgres",
                true,
                WriteMode::WriteThrough,
                RefreshMode::Disabled,
                None,
            ),
        ] {
            let label = format!("{source} writable={writable} {write_mode:?} + {refresh_mode:?}");
            let acceleration = acceleration_with_params(write_mode, &none);
            let routed =
                crate::datafusion::select_accelerated_write_mode(source, writable, write_mode);
            assert_eq!(
                pk_conflict_detection_refusal(&acceleration, refresh_mode, routed),
                expected.map(|writes| ("cayenne_pk_conflict_detection", writes)),
                "{label}"
            );
        }

        // Both spellings take effect in the accelerator, the prefixed one first,
        // and the value is matched without regard to case.
        for (params, expected) in [
            (
                vec![("pk_conflict_detection", "none")],
                Some("pk_conflict_detection"),
            ),
            (
                vec![("cayenne_pk_conflict_detection", "NONE")],
                Some("cayenne_pk_conflict_detection"),
            ),
            (
                vec![
                    ("cayenne_pk_conflict_detection", "auto"),
                    ("pk_conflict_detection", "none"),
                ],
                None,
            ),
            (vec![("cayenne_pk_conflict_detection", "auto")], None),
            (vec![], None),
        ] {
            let acceleration = acceleration_with_params(WriteMode::WriteThrough, &params);
            assert_eq!(
                pk_conflict_detection_refusal(
                    &acceleration,
                    RefreshMode::Changes,
                    crate::datafusion::AcceleratedWriteMode::WriteThrough
                )
                .map(|(param, _)| param),
                expected,
                "{params:?}"
            );
        }

        // Following the refusal's advice must load the dataset with no ignored
        // parameter left behind, whichever spellings were set: the canonical key
        // set to `auto`, and the unprefixed spelling removed when it is present.
        for params in [
            vec![
                ("cayenne_pk_conflict_detection", "none"),
                ("pk_conflict_detection", "none"),
            ],
            vec![("pk_conflict_detection", "none")],
        ] {
            let refused = acceleration_with_params(WriteMode::WriteThrough, &params);
            assert!(
                pk_conflict_detection_refusal(
                    &refused,
                    RefreshMode::Changes,
                    crate::datafusion::AcceleratedWriteMode::WriteThrough
                )
                .is_some(),
                "{params:?}: none on a CDC dataset is refused"
            );
            let advice = pk_conflict_detection_advice(&refused);
            let mut advised = refused;
            advised.params.insert(
                "cayenne_pk_conflict_detection".to_string(),
                "auto".to_string(),
            );
            if advice.contains("remove 'pk_conflict_detection'") {
                advised.params.remove("pk_conflict_detection");
            }
            assert_eq!(
                pk_conflict_detection_refusal(
                    &advised,
                    RefreshMode::Changes,
                    crate::datafusion::AcceleratedWriteMode::WriteThrough
                ),
                None,
                "{params:?}: following {advice:?} must load"
            );
            assert!(
                !advised.params.contains_key("pk_conflict_detection"),
                "{params:?}: following {advice:?} must not leave the ignored spelling: {:?}",
                advised.params
            );
        }
    }

    #[test]
    fn the_pk_conflict_detection_refusal_names_the_setting_and_the_consequence() {
        for (writes, consequence) in [
            (KeyedWrites::WriteBack, "never reach the source"),
            (KeyedWrites::Changes, "add a second row for that key"),
            (
                KeyedWrites::AcceleratorWrites,
                "add a second row for that key",
            ),
        ] {
            let message = crate::PkConflictDetectionDisabledSnafu {
                dataset_name: "orders".to_string(),
                connector: "postgres".to_string(),
                param: "cayenne_pk_conflict_detection",
                consequence: writes.consequence(),
                advice: pk_conflict_detection_advice(&acceleration_with_params(
                    spicepod::acceleration::WriteMode::WriteThrough,
                    &[("cayenne_pk_conflict_detection", "none")],
                )),
            }
            .build()
            .to_string();
            for expected in [
                "Failed to register dataset orders (postgres)",
                "'cayenne_pk_conflict_detection: none'",
                consequence,
                "Set 'cayenne_pk_conflict_detection' to 'auto'",
                "https://spiceai.org/docs/components/data-accelerators/cayenne",
            ] {
                assert!(
                    message.contains(expected),
                    "{writes:?}: the refusal must contain {expected:?}: {message}"
                );
            }
            assert!(!message.contains('\n'), "{writes:?}: one line: {message}");
        }
    }

    /// The rejection is the only account a user gets of why the dataset will not
    /// load, so it names the dataset, the setting to remove, what would go wrong,
    /// and a way out.
    #[test]
    fn the_retention_rejection_names_the_setting_and_a_way_out() {
        let message = DurableWriteBackWithRetentionSnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
            retention_setting: "acceleration.retention_period".to_string(),
        }
        .build()
        .to_string();
        for expected in [
            "orders",
            "postgres",
            "acceleration.retention_period",
            "the write would be lost",
            "acceleration.write_mode",
            "https://spiceai.org/docs/reference/spicepod/datasets#acceleration",
        ] {
            assert!(
                message.contains(expected),
                "the rejection must contain {expected:?}: {message}"
            );
        }
    }
    use crate::component::dataset::DatasetSpec;
    use crate::dataconnector::{
        ConnectorParams, DataConnectorFactory, DataConnectorResult, NewDataConnectorResult,
        register_connector_factory,
    };
    use crate::parameters::ParameterSpec;
    use async_trait::async_trait;
    use data_accelerator_api::{StoredReplicaTable, StoredReplicaTableError};
    use datafusion::datasource::TableProvider;
    use std::any::Any;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingConnectorFactory {
        creates: Arc<AtomicUsize>,
        connector: Arc<dyn DataConnector>,
    }

    impl DataConnectorFactory for CountingConnectorFactory {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn create<'a>(
            &'a self,
            _params: ConnectorParams,
            _context: &'a dyn crate::dataconnector::ConnectorContext,
        ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
            let creates = Arc::clone(&self.creates);
            let connector = Arc::clone(&self.connector);
            Box::pin(async move {
                creates.fetch_add(1, Ordering::SeqCst);
                Ok(connector)
            })
        }

        fn prefix(&self) -> &'static str {
            "counting_on_demand"
        }

        fn parameters(&self) -> &'static [ParameterSpec] {
            &[]
        }

        fn static_schema(
            &self,
            _params: &ConnectorParams,
            dataset: &DatasetSpec,
        ) -> Option<arrow_schema::SchemaRef> {
            crate::component::dataset::declared_schema::declared_schema_for(dataset)
                .ok()
                .flatten()
        }
    }

    #[derive(Debug)]
    struct CountingConnector;

    #[async_trait]
    impl DataConnector for CountingConnector {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn read_provider(
            &self,
            _context: &dyn crate::dataconnector::ConnectorContext,
            _dataset: &DatasetSpec,
        ) -> DataConnectorResult<Arc<dyn TableProvider>> {
            unimplemented!("on-demand startup should not create or read from this connector")
        }
    }

    #[tokio::test]
    async fn deferred_dataset_with_declared_columns_does_not_create_connector_at_startup() {
        use spicepod::semantic::Column;
        let creates = Arc::new(AtomicUsize::new(0));
        register_connector_factory(
            "counting_on_demand",
            Arc::new(CountingConnectorFactory {
                creates: Arc::clone(&creates),
                connector: Arc::new(CountingConnector),
            }),
        )
        .await;

        let mut dataset =
            spicepod::component::dataset::Dataset::new("counting_on_demand:any", "lazy_dataset");
        dataset.ready_state = spicepod::component::dataset::ReadyState::OnRegistration;
        dataset.columns = vec![Column::new("id").with_type("bigint")];

        let app = app::AppBuilder::new("on_demand_test")
            .with_dataset(dataset)
            .build();
        let runtime = Arc::new(crate::Runtime::builder().with_app(app).build().await);

        Arc::clone(&runtime).set_components_initializing().await;
        Arc::clone(&runtime).load_datasets().await;

        assert_eq!(creates.load(Ordering::SeqCst), 0);
        let dataset_ref = TableReference::parse_str("lazy_dataset");
        assert_eq!(
            runtime.status().get_dataset_statuses().get(&dataset_ref),
            Some(&status::ComponentStatus::Ready)
        );
        assert!(runtime.df.has_pending_initializations());
    }

    #[tokio::test]
    async fn unusable_state_location_retries_the_edited_dataset_and_cancels_removal() {
        let directory = tempfile::tempdir().expect("isolated state location");
        let state = directory.path().join("state");
        std::fs::write(&state, "blocks directory creation").expect("block state location");
        let cause = std::fs::create_dir_all(&state).expect_err("state is a file");
        let expected = format!(
            "Acceleration initialization failed: Failed to initialize local filesystem for shared state location check at {}: {cause}",
            state.display()
        );
        let accelerated = |from, name| {
            let mut ds = spicepod_dataset(from, name);
            ds.acceleration = Some(spicepod::acceleration::Acceleration {
                enabled: true,
                engine: Some("cayenne".into()),
                mode: Some(spicepod::acceleration::Mode::File),
                ..Default::default()
            });
            ds
        };
        let mut app = app::AppBuilder::new("startup_retry")
            .with_dataset(accelerated("unavailable:old", "orders"))
            .with_dataset(accelerated("unavailable:gone", "removed"))
            .build();
        app.runtime
            .params
            .insert("cayenne_vnext".into(), "enabled".into());
        app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
            location: url::Url::from_file_path(&state)
                .expect("state URL")
                .to_string(),
            params: None,
        });
        let runtime = Arc::new(
            crate::Runtime::builder()
                .with_app(app.clone())
                .build()
                .await,
        );
        runtime
            .accelerator_engine_registry
            .register_accelerator_engine(
                Engine::Cayenne,
                Arc::new(accelerator_cayenne::CayenneAccelerator::new()),
            )
            .await;
        Arc::clone(&runtime).set_components_initializing().await;
        let loading = tokio::spawn(Arc::clone(&runtime).load_datasets());
        let orders = TableReference::bare("orders");
        let removed = TableReference::bare("removed");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(5), || async {
                [&orders, &removed].iter().all(|name| {
                    runtime.dataset_loads.is_active(name)
                        && matches!(runtime.status.get_dataset_status(name), Some(status::ComponentStatus::Error(Some(message))) if message == expected)
                })
            })
            .await,
            "both loads should report the check error while retrying: {:?}",
            runtime.status.get_dataset_statuses()
        );

        register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;
        app.datasets = vec![accelerated("schema_only:new", "orders")];
        assert!(
            tokio::time::timeout(
                Duration::from_secs(5),
                Arc::clone(&runtime).apply_app(Arc::new(app))
            )
            .await
            .expect("edits must not wait for store recovery")
        );
        tokio::time::timeout(Duration::from_secs(5), loading)
            .await
            .expect("both original loads were superseded")
            .expect("join startup");
        assert!(!runtime.dataset_loads.is_active(&removed));
        assert!(
            runtime.dataset_loads.is_active(&orders),
            "the replacement must own a retry"
        );
        assert_eq!(
            runtime
                .status
                .get_dataset_status(&orders)
                .as_ref()
                .and_then(status::ComponentStatus::error_message),
            Some(expected.as_str())
        );

        std::fs::remove_file(&state).expect("unblock the writer");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                runtime.df.table_exists(&orders)
            })
            .await,
            "the edited source must load after recovery: {:?}",
            runtime.status.get_dataset_statuses()
        );
        let table = runtime.df.get_table(&orders).await.expect("edited table");
        assert_eq!(table.schema().fields(), empty_table().schema().fields());
        assert!(!runtime.df.table_exists(&removed));
        runtime.status.mark_shutdown();
    }

    #[tokio::test]
    async fn a_replica_of_an_otlp_dataset_is_not_ready_before_its_writer_has_loaded_it() {
        let directory = tempfile::tempdir().expect("state location");
        let mut dataset = spicepod_dataset("otlp:logs", "events");
        dataset.access = spicepod::component::access::AccessMode::ReadWrite;
        dataset.acceleration = Some(spicepod::acceleration::Acceleration {
            enabled: true,
            engine: Some("cayenne".into()),
            mode: Some(spicepod::acceleration::Mode::File),
            ..Default::default()
        });
        let mut app = app::AppBuilder::new("otlp_replica")
            .with_dataset(dataset)
            .build();
        app.runtime
            .params
            .insert("cayenne_vnext".into(), "enabled".into());
        app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
            location: url::Url::from_directory_path(directory.path())
                .expect("state URL")
                .to_string(),
            params: None,
        });
        let runtime = Arc::new(
            crate::Runtime::builder()
                .with_app(app.clone())
                .build()
                .await,
        );
        let engine = Arc::new(
            super::super::dataset_initialization::tests::FlakyInitAccelerator::new(Arc::new(
                accelerator_cayenne::CayenneAccelerator::new(),
            )),
        );
        *engine.role.lock() = Some(data_accelerator_api::WriterRole {
            read_replica_of: None,
            writes: tokio::sync::watch::channel(false).1,
            writer: tokio::sync::watch::channel(Some("writer".into())).1,
            reopens: tokio::sync::watch::channel(0).1,
        });
        runtime
            .accelerator_engine_registry
            .register_accelerator_engine(Engine::Cayenne, engine)
            .await;
        Arc::clone(&runtime).set_components_initializing().await;
        tokio::time::timeout(
            Duration::from_secs(60),
            Arc::clone(&runtime).load_datasets(),
        )
        .await
        .expect("the replica registers");

        let events = TableReference::bare("events");
        let registered = runtime
            .df
            .get_accelerated_table_provider("events")
            .await
            .expect("registered");
        let accelerated = spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
            registered.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .expect("an accelerated table");
        let ready = Some(status::ComponentStatus::Ready);
        assert_eq!(accelerated.takes_shared_writes(), Some(false), "premise");
        assert!(!accelerated.refresher().initial_load_completed());
        assert_ne!(runtime.status.get_dataset_status(&events), ready);

        let dataset = Arc::clone(&runtime)
            .get_valid_datasets(&Arc::new(app), LogErrors(false))
            .remove(0);
        crate::dataaccelerator::spice_sys::sidecar_for(
            dataset.as_ref(),
            runtime.accelerator_engine_registry(),
            runtime_acceleration::sidecar::OpenOption::CreateIfNotExists,
        )
        .await
        .expect("sidecar")
        .blob_checkpoint_store(runtime_checkpoint_api::INITIAL_LOAD_TABLE)
        .expect("initial load record")
        .upsert("loaded")
        .await
        .expect("record the writer's load");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                runtime.status.get_dataset_status(&events) == ready
            })
            .await,
            "the replica is ready once its writer has loaded the dataset"
        );
        runtime.status.mark_shutdown();
    }

    #[tokio::test]
    async fn read_replica_loads_full_changes_and_append_with_zero_connector_calls() {
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::common::{Constraint, Constraints};
        use spicepod::{
            acceleration::{Mode, RefreshMode},
            component::runtime::RuntimeState,
        };

        let creates = Arc::new(AtomicUsize::new(0));
        register_connector_factory(
            "replica_never_connect",
            Arc::new(CountingConnectorFactory {
                creates: Arc::clone(&creates),
                connector: Arc::new(CountingConnector),
            }),
        )
        .await;

        let local_creates = Arc::new(AtomicUsize::new(0));
        register_connector_factory(
            "replica_local_test",
            Arc::new(CountingConnectorFactory {
                creates: Arc::clone(&local_creates),
                connector: Arc::new(SchemaOnlyConnector),
            }),
        )
        .await;

        let directory = tempfile::tempdir().expect("isolated state location");
        let location = url::Url::from_directory_path(directory.path())
            .expect("state location URL")
            .to_string();
        let build_app = |with_missing_secrets: bool| {
            let mut builder = app::AppBuilder::new("copy_load");
            for (name, refresh_mode) in [
                ("orders_full", RefreshMode::Full),
                ("orders_changes", RefreshMode::Changes),
                ("orders_append", RefreshMode::Append),
                ("orders_empty", RefreshMode::Full),
                ("orders_late", RefreshMode::Full),
            ] {
                let mut dataset = spicepod_dataset("replica_never_connect:orders", name);
                if with_missing_secrets {
                    dataset.params =
                        Some(spicepod::param::Params::from_string_map(HashMap::from([(
                            "password".into(),
                            "${ env:SPICE_REPLICA_TEST_MISSING_PASSWORD }".into(),
                        )])));
                }
                dataset.acceleration = Some(spicepod::acceleration::Acceleration {
                    enabled: true,
                    engine: Some("cayenne".into()),
                    mode: Some(Mode::File),
                    refresh_check_interval: (refresh_mode == RefreshMode::Full)
                        .then(|| "10m".into()),
                    refresh_mode: Some(refresh_mode),
                    refresh_on_startup: spicepod::acceleration::RefreshOnStartup::Always,
                    ..Default::default()
                });
                builder = builder.with_dataset(dataset);
            }
            if with_missing_secrets {
                builder = builder
                    .with_dataset(spicepod_dataset("replica_local_test:any", "instance_local"));
            }
            let mut app = builder.build();
            app.runtime
                .params
                .insert("cayenne_vnext".into(), "enabled".into());
            app.runtime.state = Some(RuntimeState {
                location: location.clone(),
                params: None,
            });
            app
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "OrderId",
            DataType::Int64,
            false,
        )]));
        let constraints = Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![0])]);
        let writer_app = build_app(false);
        let writer = Arc::new(
            crate::Runtime::builder()
                .with_app(writer_app.clone())
                .build()
                .await,
        );
        writer
            .accelerator_engine_registry
            .register_accelerator_engine(
                Engine::Cayenne,
                Arc::new(accelerator_cayenne::CayenneAccelerator::new()),
            )
            .await;
        let writer_datasets =
            Arc::clone(&writer).get_valid_datasets(&Arc::new(writer_app), LogErrors(false));
        let create_orders = |dataset: Arc<Dataset>| {
            let writer = Arc::clone(&writer);
            let schema = Arc::clone(&schema);
            let constraints = constraints.clone();
            async move {
                let settings = dataset.acceleration.as_ref().expect("file acceleration");
                let provider = writer
                    .accelerator_engine_registry
                    .create_accelerator_table(
                        dataset.name.clone(),
                        Arc::clone(&schema),
                        Some(&constraints),
                        settings,
                        writer.secrets(),
                        Some(dataset.as_ref()),
                        Arc::clone(&writer.df.ctx),
                    )
                    .await
                    .expect("create writer table");
                writer
                    .df
                    .ctx
                    .register_table(dataset.name.clone(), provider)
                    .expect("register writer table");
            }
        };
        let insert_orders = |dataset: Arc<Dataset>| {
            let writer = Arc::clone(&writer);
            async move {
                writer
                    .df
                    .ctx
                    .sql(&format!("INSERT INTO {} VALUES (7), (42)", dataset.name))
                    .await
                    .expect("plan test insert")
                    .collect()
                    .await
                    .expect("commit two rows");
            }
        };
        // As a writer does once its refresh completes the initial load.
        let record_initial_load = |dataset: Arc<Dataset>| {
            let registry = writer.accelerator_engine_registry();
            async move {
                crate::dataaccelerator::spice_sys::sidecar_for(
                    dataset.as_ref(),
                    registry,
                    runtime_acceleration::sidecar::OpenOption::CreateIfNotExists,
                )
                .await
                .expect("writer sidecar")
                .blob_checkpoint_store(runtime_checkpoint_api::INITIAL_LOAD_TABLE)
                .expect("initial load record")
                .upsert("loaded")
                .await
                .expect("record the initial load");
            }
        };
        for dataset in &writer_datasets {
            if dataset.name.table() != "orders_late" {
                create_orders(Arc::clone(dataset)).await;
                if dataset.name.table() != "orders_empty" {
                    insert_orders(Arc::clone(dataset)).await;
                }
                record_initial_load(Arc::clone(dataset)).await;
            }
        }

        let change_source = writer_datasets
            .iter()
            .find(|dataset| dataset.name.table() == "orders_changes")
            .expect("writer change-feed dataset");
        assert_eq!(
            crate::Runtime::waits_for_source_reason(change_source).as_deref(),
            Some("`refresh_mode: changes`")
        );
        assert!(matches!(
            writer
                .try_load_dataset_once(Arc::clone(change_source), BootstrapStatus::None, None)
                .await,
            Err(crate::Error::AcceleratedTableInvalidChanges { .. })
        ));
        assert_eq!(
            creates.swap(0, Ordering::SeqCst),
            1,
            "the writer attempted its source"
        );

        // Present the committed local objects under a copy role, just as a
        // moved format record would be seen on a replicated location.
        std::fs::write(
            directory.path().join("_spice/format.json"),
            r#"{"format-version":1,"location":"s3://us-bucket/spice"}"#,
        )
        .expect("write the copied format record");
        let replica = Arc::new(
            crate::Runtime::builder()
                .with_app(build_app(true))
                .build()
                .await,
        );
        replica
            .accelerator_engine_registry
            .register_accelerator_engine(
                Engine::Cayenne,
                Arc::new(
                    super::super::dataset_initialization::tests::FlakyInitAccelerator::new(
                        Arc::new(accelerator_cayenne::CayenneAccelerator::new()),
                    ),
                ),
            )
            .await;
        Arc::clone(&replica).set_components_initializing().await;
        let loading = tokio::spawn(Arc::clone(&replica).load_datasets());
        let late = TableReference::bare("orders_late");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(15), || async {
                replica.status.dataset_waiting_for_arrival(&late).is_some()
            })
            .await,
            "late table remains initializing while it arrives"
        );
        assert_eq!(
            replica.status.dataset_waiting_for_arrival(&late),
            Some(format!(
                "Dataset 'orders_late' (cayenne) has not arrived in '{location}' yet. Check that replication into this location is running; the instance retries."
            ))
        );
        assert_eq!(
            replica.status.get_dataset_statuses().get(&late),
            Some(&status::ComponentStatus::Initializing)
        );
        assert!(!replica.df.table_exists(&late));
        assert_eq!(creates.load(Ordering::SeqCst), 0);

        let late_dataset = writer_datasets
            .iter()
            .find(|dataset| dataset.name == late)
            .expect("writer dataset held back");
        // Neither the empty table nor its rows are served before the writer has
        // completed the initial load. A replica takes over what its copy holds in 1 s.
        for loaded in [false, true] {
            if loaded {
                insert_orders(Arc::clone(late_dataset)).await;
            } else {
                create_orders(Arc::clone(late_dataset)).await;
            }
            let served = test_framework::utils::wait_until_true(Duration::from_secs(4), || async {
                replica.df.table_exists(&late)
                    || replica.status.get_dataset_statuses().get(&late)
                        != Some(&status::ComponentStatus::Initializing)
            })
            .await;
            assert!(
                !served,
                "served before the initial load, rows committed: {loaded}, statuses: {:?}",
                replica.status.get_dataset_statuses()
            );
            replica
                .df
                .ctx
                .sql("SELECT count(*) FROM orders_late")
                .await
                .expect_err("a query must fail rather than count no rows");
        }
        record_initial_load(Arc::clone(late_dataset)).await;

        for name in [
            "orders_full",
            "orders_changes",
            "orders_append",
            "orders_empty",
            "orders_late",
        ] {
            let table_ref = TableReference::bare(name);
            assert!(
                test_framework::utils::wait_until_true(Duration::from_secs(15), || async {
                    replica.status.get_dataset_statuses().get(&table_ref)
                        == Some(&status::ComponentStatus::Ready)
                })
                .await,
                "{name} must be serving, statuses: {:?}",
                replica.status.get_dataset_statuses()
            );
            let table = replica
                .df
                .get_table(&table_ref)
                .await
                .expect("replica table");
            assert_eq!(table.schema().fields(), schema.fields());
            assert_eq!(table.constraints(), Some(&constraints));
            assert_eq!(
                replica.status.dataset_writer(&table_ref),
                status::WriterKnown::ReadReplica("s3://us-bucket/spice".into()),
            );
            assert_eq!(
                replica.status.dataset_freshness(&table_ref).next_refresh,
                None
            );
            let accelerated = spice_table::find_layer::<crate::accelerated::AcceleratedTable>(
                table.as_ref(),
                spice_table::LayerWalk::Read,
            )
            .expect("read-only acceleration registered");
            assert!(accelerated.refresh_trigger().is_none());
            let refresh_error = format!(
                "Failed to refresh dataset '{name}' (cayenne): this instance is a read replica of 's3://us-bucket/spice' and does not refresh datasets. Refresh it on the deployment that writes that location."
            );
            assert_eq!(
                replica
                    .df
                    .refresh_table(&table_ref, None)
                    .await
                    .expect_err("refuse API refresh")
                    .to_string(),
                refresh_error
            );
            assert_eq!(
                accelerated
                    .trigger_refresh(None)
                    .await
                    .expect_err("refuse direct refresh")
                    .to_string(),
                refresh_error
            );
            assert_eq!(
                accelerated
                    .trigger_reload()
                    .await
                    .expect_err("refuse direct reload trigger")
                    .to_string(),
                refresh_error
            );
            assert_eq!(
                replica
                    .df
                    .update_refresh_sql(table_ref.clone(), "invalid SQL".to_string())
                    .await
                    .expect_err("refuse changing refresh SQL")
                    .to_string(),
                refresh_error
            );
            assert_eq!(
                replica
                    .df
                    .update_partition_filters(table_ref.clone(), None)
                    .await
                    .expect_err("refuse changing refresh partitions")
                    .to_string(),
                refresh_error
            );
            let write_error = format!(
                "Failed to write to dataset '{name}' (cayenne): this instance is a read replica of 's3://us-bucket/spice' and does not write to datasets. Write to it on the deployment that writes that location."
            );
            assert_eq!(
                replica
                    .df
                    .write_data(
                        &table_ref,
                        crate::dataupdate::DataUpdate {
                            schema: Arc::clone(&schema),
                            data: vec![],
                            update_type: crate::dataupdate::UpdateType::Append,
                        }
                    )
                    .await
                    .expect_err("refuse write API")
                    .to_string(),
                write_error
            );
            let write = replica
                .df
                .ctx
                .sql(&format!("INSERT INTO {name} VALUES (99)"))
                .await
                .expect("plan insert against the read replica");
            assert!(
                write
                    .collect()
                    .await
                    .expect_err("refuse SQL insert")
                    .to_string()
                    .ends_with(&write_error)
            );
            let query = replica
                .df
                .ctx
                .sql(&format!(
                    r#"SELECT "OrderId" FROM {name} ORDER BY "OrderId""#
                ))
                .await
                .expect("plan stored query");
            let columns = Arc::new(query.schema().as_arrow().clone());
            let rows = query.collect().await.expect("query copied rows");
            assert_eq!(
                arrow::util::pretty::pretty_format_batches_with_schema(columns, &rows)
                    .expect("format rows")
                    .to_string(),
                if name == "orders_empty" {
                    "+---------+\n| OrderId |\n+---------+\n+---------+"
                } else {
                    "+---------+\n| OrderId |\n+---------+\n| 7       |\n| 42      |\n+---------+"
                }
            );
        }
        assert_eq!(replica.status.dataset_waiting_for_arrival(&late), None);
        let app = replica.read_app().await.expect("replica Spicepod");
        let configured = Arc::clone(&replica).get_valid_datasets(&app, LogErrors(false));
        let info = crate::dataset_info::dataset_infos(&replica.df, &configured, true);
        let orders = info
            .iter()
            .find(|info| info.name == "orders_full")
            .expect("orders listed in status");
        assert_eq!(orders.writer, None);
        tokio::time::timeout(Duration::from_secs(10), loading)
            .await
            .expect("late arrival finishes load")
            .expect("dataset load task");
        assert_eq!(local_creates.load(Ordering::SeqCst), 1);
        let local = replica
            .df
            .get_table(&TableReference::bare("instance_local"))
            .await
            .expect("instance-local source provider");
        assert_eq!(local.schema().field(0).name(), "id");

        let mut reloaded = build_app(true);
        let changed = reloaded
            .datasets
            .iter_mut()
            .find(|dataset| dataset.name == "orders_full")
            .expect("full dataset");
        changed
            .acceleration
            .as_mut()
            .expect("configured acceleration")
            .on_zero_results = spicepod::acceleration::ZeroResultsAction::UseSource;
        assert!(Arc::clone(&replica).apply_app(Arc::new(reloaded)).await);
        let full = TableReference::bare("orders_full");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(15), || async {
                replica.status.get_dataset_statuses().get(&full)
                    == Some(&status::ComponentStatus::Ready)
            })
            .await,
            "reloaded copy is ready"
        );
        let fallback = replica
            .df
            .ctx
            .sql(r#"SELECT "OrderId" FROM orders_full WHERE "OrderId" = 0"#)
            .await
            .expect("plan a fallback query")
            .collect()
            .await
            .expect_err("refuse source fallback");
        assert!(fallback.to_string().contains(
            "this instance is a read replica of 's3://us-bucket/spice' and does not read the source."
        ), "{fallback}");
        assert_eq!(creates.load(Ordering::SeqCst), 0);
        assert_eq!(local_creates.load(Ordering::SeqCst), 1);
        replica.status.mark_shutdown();
        writer.status.mark_shutdown();
    }

    #[tokio::test]
    async fn elasticsearch_full_text_requires_acceleration() {
        let mut dataset = spicepod::component::dataset::Dataset::new("file:data.csv", "docs");
        dataset.columns = vec![
            spicepod::semantic::Column::new("body").with_full_text_search(
                spicepod::semantic::FullTextSearchConfig::enabled().with_row_id("id"),
            ),
        ];
        dataset.full_text_search = Some(spicepod::fts::FtsStore {
            enabled: true,
            engine: Some("elasticsearch".to_string()),
            params: None,
        });

        let app = app::AppBuilder::new("fts_validation")
            .with_dataset(dataset.clone())
            .build();
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let dataset = DatasetBuilder::try_from(dataset)
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(runtime)
            .build()
            .expect("valid runtime dataset");

        let err = validate_dataset(&Arc::new(dataset))
            .expect_err("elasticsearch fts should require acceleration");
        assert!(
            err.to_string()
                .contains("acceleration is required for full text search"),
            "unexpected error: {err}"
        );
    }

    /// The #12415 regression: `ConnectorParamsBuilder::build` resolves the factory first and
    /// fails with `InvalidConnectorType`, which names no alternative, so the
    /// suggestion-bearing `UnknownDataConnector` written for this case was unreachable.
    #[tokio::test]
    async fn a_misspelled_dataset_connector_suggests_the_closest_connector() {
        register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;

        let app = Arc::new(app::AppBuilder::new("connector_typo").build());
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let spec = spicepod::component::dataset::Dataset::new("schema_onl:any", "typo_dataset");
        let dataset = DatasetBuilder::try_from(spec)
            .expect("valid dataset builder")
            .with_app(app)
            .with_runtime(Arc::clone(&runtime))
            .build()
            .expect("valid runtime dataset");

        let err = runtime
            .get_dataconnector_from_dataset(Arc::new(dataset))
            .await
            .expect_err("a `from:` naming an unregistered connector must fail");

        assert!(
            matches!(err, Error::UnknownDataConnector { .. }),
            "expected UnknownDataConnector, got: {err}"
        );
        assert!(
            err.to_string().contains("Did you mean 'schema_only'?"),
            "the error should name the closest registered connector: {err}"
        );
    }

    /// ODBC is the one unregistered name that is not a typo: it is a real connector this build
    /// may simply lack, so it gets the build instruction instead of a lookalike suggestion.
    #[tokio::test]
    async fn an_unregistered_odbc_connector_reports_the_missing_build() {
        let err = unknown_data_connector(ODBC_DATACONNECTOR).await;

        assert!(
            matches!(err, Error::OdbcNotInstalled),
            "expected OdbcNotInstalled, got: {err}"
        );
    }

    /// `ScyllaDB` is not in the default build either, so a `from: scylladb:` earns the same
    /// build-or-Enterprise instruction rather than a "did you mean" over what is registered.
    #[tokio::test]
    async fn an_unregistered_scylladb_connector_reports_the_missing_build() {
        let err = unknown_data_connector(SCYLLADB_DATACONNECTOR).await;

        assert!(
            matches!(err, Error::DataConnectorNotInBuild { .. }),
            "expected DataConnectorNotInBuild, got: {err}"
        );

        let message = err.to_string();
        assert_eq!(
            message,
            "This build of Spice.ai does not include the scylladb data connector. \
Build Spice.ai OSS with the `scylladb` feature enabled, or use the Enterprise distribution of \
Spice.ai. Learn more at https://docs.spice.ai/docs/enterprise",
            "the message must keep the connector, the feature to build, and the Enterprise link"
        );
    }

    /// `ConnectorParamsBuilder` resolves the factory itself, so it carries the same message for
    /// the callers that reach it without first checking the registry.
    #[tokio::test]
    async fn scylladb_params_report_the_missing_build() {
        let app = app::AppBuilder::new("scylladb_not_built").build();
        let runtime = crate::Runtime::builder().build().await;

        let dataset = DatasetBuilder::try_new("scylladb:orders".to_string(), "orders")
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::new(runtime))
            .build()
            .expect("valid runtime dataset");

        let secrets = Arc::new(tokio::sync::RwLock::new(runtime_secrets::Secrets::default()));
        let Err(err) = ConnectorParamsBuilder::for_dataset(SCYLLADB_DATACONNECTOR.into(), &dataset)
            .build(secrets, tokio::runtime::Handle::current())
            .await
        else {
            panic!("a scylladb dataset must fail on a build without the connector")
        };

        assert_eq!(
            err.to_string(),
            "Failed to initialize the dataset orders (scylladb). This build of Spice.ai does not \
include the scylladb data connector. Build Spice.ai OSS with the `scylladb` feature enabled, or \
use the Enterprise distribution of Spice.ai. Learn more at https://docs.spice.ai/docs/enterprise",
            "the message must name the dataset, the feature to build, and the Enterprise link"
        );
    }

    struct SchemaOnlyConnectorFactory;

    impl DataConnectorFactory for SchemaOnlyConnectorFactory {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn create<'a>(
            &'a self,
            _params: ConnectorParams,
            _context: &'a dyn crate::dataconnector::ConnectorContext,
        ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
            Box::pin(async { Ok(Arc::new(SchemaOnlyConnector) as Arc<dyn DataConnector>) })
        }

        fn prefix(&self) -> &'static str {
            "schema_only"
        }

        fn parameters(&self) -> &'static [ParameterSpec] {
            &[]
        }
    }

    #[derive(Debug)]
    struct SchemaOnlyConnector;

    #[async_trait]
    impl DataConnector for SchemaOnlyConnector {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn read_provider(
            &self,
            _context: &dyn crate::dataconnector::ConnectorContext,
            _dataset: &DatasetSpec,
        ) -> DataConnectorResult<Arc<dyn TableProvider>> {
            Ok(empty_table())
        }
    }

    /// A connector whose construction never completes — a source that accepts
    /// the connection attempt and never answers.
    ///
    /// The other shape of the same hazard is a construction that fails
    /// *transiently*, which `load_dataset` retries with unbounded backoff. Both
    /// leave an inline await with nothing to come back from, and the fix is one
    /// `tokio::spawn` that does not care which it was, so one fixture covers it.
    /// This one is preferred because it writes no metrics: a failing load
    /// increments the process-wide `dataset_load_errors` counter that
    /// `a_dataset_connector_failure_counts_one_load_error` reads as a delta.
    struct UnreachableConnectorFactory;

    impl DataConnectorFactory for UnreachableConnectorFactory {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn create<'a>(
            &'a self,
            _params: ConnectorParams,
            _context: &'a dyn crate::dataconnector::ConnectorContext,
        ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
            Box::pin(std::future::pending())
        }

        fn prefix(&self) -> &'static str {
            "never_reachable"
        }

        fn parameters(&self) -> &'static [ParameterSpec] {
            &[]
        }
    }

    fn spicepod_dataset(from: &str, name: &str) -> spicepod::component::dataset::Dataset {
        spicepod::component::dataset::Dataset::new(from, name)
    }

    /// An empty single-column table: a schema for a connector to answer with, and a real
    /// registration for the removal path to deregister rather than passing over a name
    /// that was never there.
    fn empty_table() -> Arc<dyn TableProvider> {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        Arc::new(
            datafusion::datasource::MemTable::try_new(schema, vec![vec![]])
                .expect("empty MemTable with a single column"),
        )
    }

    /// Regression test for #12862: `apply_dataset_diff` awaited each added
    /// dataset's `load_dataset` inline, and a load that does not complete — a
    /// source that never answers, or a transient failure retried with unbounded
    /// Fibonacci backoff — therefore parked that apply. `apply_app` holds
    /// `apply_app_lock` across the whole diff, so every apply queued behind it
    /// was parked too, until the process restarted.
    ///
    /// The bound here is wall-clock on purpose: the failure it guards against is
    /// an apply that never returns, so the assertion has to be "returns at all".
    #[tokio::test]
    async fn an_unreachable_added_dataset_does_not_block_the_apply() {
        register_connector_factory("never_reachable", Arc::new(UnreachableConnectorFactory)).await;
        register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;

        let runtime = Arc::new(
            crate::Runtime::builder()
                .with_app(app::AppBuilder::new("bounded_apply").build())
                .build()
                .await,
        );

        let reloaded = Arc::new(
            app::AppBuilder::new("bounded_apply")
                .with_dataset(spicepod_dataset("never_reachable:any", "unreachable"))
                .with_dataset(spicepod_dataset("schema_only:any", "healthy"))
                .build(),
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&runtime).apply_app(reloaded)
            )
            .await
            .expect("an added dataset that cannot load must not hold the apply lock"),
            "the reloaded spicepod differs from the booted one, so it must apply"
        );

        let healthy = TableReference::parse_str("healthy");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                matches!(
                    runtime.status().get_dataset_statuses().get(&healthy),
                    Some(status::ComponentStatus::Ready | status::ComponentStatus::Refreshing)
                )
            })
            .await,
            "the dataset alongside the unreachable one must still become queryable"
        );

        // The lock is only proven released by a second apply completing while the
        // first apply's dataset is still stuck in the background.
        let third = Arc::new(
            app::AppBuilder::new("bounded_apply")
                .with_dataset(spicepod_dataset("never_reachable:any", "unreachable"))
                .with_dataset(spicepod_dataset("schema_only:any", "healthy"))
                .with_dataset(spicepod_dataset("schema_only:any", "healthy_too"))
                .build(),
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&runtime).apply_app(third)
            )
            .await
            .expect("a later apply must not inherit the earlier apply's wait"),
            "the third spicepod adds a dataset, so it must apply"
        );

        // The stuck load's task outlives the test holding its own `Arc<Runtime>`;
        // marking shutdown will not unstick a connector already inside `create`,
        // but it stops the runtime the remaining assertions no longer need.
        runtime.status.mark_shutdown();
    }

    /// A connector whose construction waits until its test opens `gate`, and then
    /// returns a table with a `stale` column. Each test uses its own prefix and
    /// gate, because the connector registry is process-wide.
    struct GatedStaleConnectorFactory {
        prefix: &'static str,
        gate: &'static Semaphore,
    }

    impl DataConnectorFactory for GatedStaleConnectorFactory {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn create<'a>(
            &'a self,
            _params: ConnectorParams,
            _context: &'a dyn crate::dataconnector::ConnectorContext,
        ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
            Box::pin(async {
                let _open = self.gate.acquire().await;
                Ok(Arc::new(StaleConnector) as Arc<dyn DataConnector>)
            })
        }

        fn prefix(&self) -> &'static str {
            self.prefix
        }

        fn parameters(&self) -> &'static [ParameterSpec] {
            &[]
        }
    }

    #[derive(Debug)]
    struct StaleConnector;

    #[async_trait]
    impl DataConnector for StaleConnector {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn read_provider(
            &self,
            _context: &dyn crate::dataconnector::ConnectorContext,
            _dataset: &DatasetSpec,
        ) -> DataConnectorResult<Arc<dyn TableProvider>> {
            let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "stale",
                arrow_schema::DataType::Int64,
                false,
            )]));
            let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![]])
                .expect("empty MemTable with a single column");
            Ok(Arc::new(table) as Arc<dyn TableProvider>)
        }
    }

    /// Regression test for #1458: a dataset whose load had not succeeded yet was
    /// corrected in the Spicepod, and the load of the earlier configuration kept
    /// running. When that source answered, its load registered the earlier
    /// configuration over the corrected one, so queries read the wrong source
    /// while `/v1/datasets` reported the corrected one.
    ///
    /// The last wait is for something that must not happen, so it is bounded by
    /// wall-clock: on the unfixed code the stale registration lands within
    /// milliseconds of the gate opening.
    #[tokio::test]
    async fn a_corrected_dataset_is_not_overwritten_by_its_earlier_load() {
        static GATE: Semaphore = Semaphore::const_new(0);
        register_connector_factory(
            "gated",
            Arc::new(GatedStaleConnectorFactory {
                prefix: "gated",
                gate: &GATE,
            }),
        )
        .await;
        register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;

        let runtime = Arc::new(
            crate::Runtime::builder()
                .with_app(app::AppBuilder::new("corrected").build())
                .build()
                .await,
        );
        let first = Arc::new(
            app::AppBuilder::new("corrected")
                .with_dataset(spicepod_dataset("gated:earlier", "t"))
                .build(),
        );
        assert!(Arc::clone(&runtime).apply_app(first).await);

        let corrected = Arc::new(
            app::AppBuilder::new("corrected")
                .with_dataset(spicepod_dataset("schema_only:any", "t"))
                .build(),
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&runtime).apply_app(corrected)
            )
            .await
            .expect("correcting a dataset must not wait for its earlier load's source"),
            "the corrected spicepod differs from the first one, so it must apply"
        );

        let t = TableReference::parse_str("t");
        let columns = || async {
            runtime.df.get_table(&t).await.map(|table| {
                table
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect::<Vec<_>>()
            })
        };
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                columns().await.is_some()
            })
            .await,
            "the corrected dataset must register"
        );
        assert_eq!(columns().await, Some(vec!["id".to_string()]));

        // The earlier configuration's source answers now.
        GATE.add_permits(Semaphore::MAX_PERMITS);

        let overwritten =
            test_framework::utils::wait_until_true(Duration::from_secs(3), || async {
                columns().await != Some(vec!["id".to_string()])
            })
            .await;
        assert!(
            !overwritten,
            "the earlier configuration's load registered over the corrected dataset: {:?}",
            columns().await
        );

        runtime.status.mark_shutdown();
    }

    /// A connector whose first construction fails with a retriable error, and
    /// every later one returns a table with an `id` column.
    struct FailsOnceConnectorFactory {
        prefix: &'static str,
        failed: &'static std::sync::atomic::AtomicBool,
    }

    impl DataConnectorFactory for FailsOnceConnectorFactory {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn create<'a>(
            &'a self,
            _params: ConnectorParams,
            _context: &'a dyn crate::dataconnector::ConnectorContext,
        ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
            Box::pin(async {
                if self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    Ok(Arc::new(SchemaOnlyConnector) as Arc<dyn DataConnector>)
                } else {
                    Err(Box::new(std::io::Error::other("source not available yet"))
                        as Box<dyn std::error::Error + Send + Sync>)
                }
            })
        }

        fn prefix(&self) -> &'static str {
            self.prefix
        }

        fn parameters(&self) -> &'static [ParameterSpec] {
            &[]
        }
    }

    /// #1458, when the corrected configuration's source is not available yet
    /// either: the dataset never registered, so the correction must keep
    /// retrying its own source, as a newly added dataset does, rather than try
    /// it once and leave the dataset in error until the next Spicepod change.
    #[tokio::test]
    async fn a_corrected_dataset_retries_until_its_source_answers() {
        static FAILED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        register_connector_factory("never_reachable", Arc::new(UnreachableConnectorFactory)).await;
        register_connector_factory(
            "fails_once",
            Arc::new(FailsOnceConnectorFactory {
                prefix: "fails_once",
                failed: &FAILED,
            }),
        )
        .await;

        let runtime = Arc::new(
            crate::Runtime::builder()
                .with_app(app::AppBuilder::new("corrected_retry").build())
                .build()
                .await,
        );
        let first = Arc::new(
            app::AppBuilder::new("corrected_retry")
                .with_dataset(spicepod_dataset("never_reachable:earlier", "t"))
                .build(),
        );
        assert!(Arc::clone(&runtime).apply_app(first).await);

        let corrected = Arc::new(
            app::AppBuilder::new("corrected_retry")
                .with_dataset(spicepod_dataset("fails_once:any", "t"))
                .build(),
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&runtime).apply_app(corrected)
            )
            .await
            .expect("correcting a dataset must not wait for its earlier load's source"),
            "the corrected spicepod differs from the first one, so it must apply"
        );

        let t = TableReference::parse_str("t");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                runtime.df.table_exists(&t)
            })
            .await,
            "the corrected dataset must register once its source answers"
        );
        assert!(
            FAILED.load(std::sync::atomic::Ordering::SeqCst),
            "the corrected source's first attempt must have failed, or this test proves nothing"
        );

        runtime.status.mark_shutdown();
    }

    /// #1458, for a load queued behind another: a `localpod` dataset waits for its
    /// parent's load before its own starts, and one removed from the Spicepod
    /// while it waits must not register once the parent loads.
    #[tokio::test]
    async fn a_removed_localpod_dataset_waiting_for_its_parent_never_registers() {
        static GATE: Semaphore = Semaphore::const_new(0);
        register_connector_factory(
            "gated_parent",
            Arc::new(GatedStaleConnectorFactory {
                prefix: "gated_parent",
                gate: &GATE,
            }),
        )
        .await;

        let runtime = Arc::new(
            crate::Runtime::builder()
                .with_app(app::AppBuilder::new("queued_child").build())
                .build()
                .await,
        );
        let parent = || spicepod_dataset("gated_parent:any", "parent");
        let with_child = Arc::new(
            app::AppBuilder::new("queued_child")
                .with_dataset(parent())
                .with_dataset(spicepod_dataset("localpod:parent", "child"))
                .build(),
        );
        assert!(Arc::clone(&runtime).apply_app(with_child).await);

        let without_child = Arc::new(
            app::AppBuilder::new("queued_child")
                .with_dataset(parent())
                .build(),
        );
        assert!(
            tokio::time::timeout(
                Duration::from_secs(30),
                Arc::clone(&runtime).apply_app(without_child)
            )
            .await
            .expect("removing a queued dataset must not wait for its parent"),
            "the spicepod without the child differs, so it must apply"
        );

        GATE.add_permits(Semaphore::MAX_PERMITS);

        let parent_ref = TableReference::parse_str("parent");
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                runtime.df.table_exists(&parent_ref)
            })
            .await,
            "the parent must load once its source answers"
        );
        let child_ref = TableReference::parse_str("child");
        let registered = test_framework::utils::wait_until_true(Duration::from_secs(3), || async {
            runtime.df.table_exists(&child_ref)
        })
        .await;
        assert!(
            !registered,
            "a localpod dataset removed from the Spicepod registered once its parent loaded"
        );

        runtime.status.mark_shutdown();
    }

    /// The wait a hot reload performs on the recreated table's first refresh.
    /// #12862: it was untimed, and `apply_app_lock` is held across it.
    mod hot_reload_initial_refresh {
        use super::*;
        use crate::accelerated::refresh_completion::RefreshCompletion;
        use tokio_util::sync::CancellationToken;

        /// A completion signal no refresh ever reports on. The recorder comes
        /// back with the waiter and has to be held for the length of the wait:
        /// dropping it releases the waiter, which is the opposite of what these
        /// arms are asking for.
        fn silent() -> (RefreshCompletion, RefreshCompletionWaiter) {
            let completion = RefreshCompletion::new();
            let waiter = completion.any();
            (completion, waiter)
        }

        /// The production bound, so these arms cannot drift from it. A paused
        /// clock makes its size irrelevant to how long they take.
        const TIMEOUT: Duration = HOT_RELOAD_INITIAL_REFRESH_TIMEOUT;

        fn reloading() -> TableReference {
            TableReference::bare("reloading")
        }

        /// A table already loaded when the wait begins must not wait at all —
        /// the refresh finished before the reload got here.
        #[tokio::test(start_paused = true)]
        async fn an_already_loaded_table_does_not_wait() {
            let (_recorder, waiter) = silent();
            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(
                &reloading(),
                &|| true,
                waiter,
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect("a table that has already loaded needs no completion");

            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "a loaded table must be recognised before the wait, not after it"
            );
        }

        /// The ordinary case: the refresh completes and reports it.
        #[tokio::test(start_paused = true)]
        async fn a_reported_completion_ends_the_wait() {
            let completion = RefreshCompletion::new();
            let waiter = completion.any();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                completion.record_untriggered();
            });

            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(
                &reloading(),
                &|| false,
                waiter,
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect("a reported refresh completes the wait");

            assert!(
                started.elapsed() < TIMEOUT,
                "the wait must end on the completion, not on the bound"
            );
        }

        /// Regression test for #13086. A refresh that finished before the reload
        /// reached this wait must end it at once. The edge-triggered signal this
        /// replaced had nothing left to report by then, so the reload spent the
        /// whole bound and then discarded a table that was loaded.
        #[tokio::test(start_paused = true)]
        async fn a_completion_that_predates_the_wait_ends_it_immediately() {
            let completion = RefreshCompletion::new();
            completion.record_untriggered();

            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(
                &reloading(),
                &|| false,
                completion.any(),
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect("a refresh that already completed must end the wait");

            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "a completion recorded before the wait must be observed, not waited out"
            );
        }

        /// Regression test for #13086. A cluster scheduler runs no refresh
        /// locally and closes the table's completion signal instead, which must
        /// end the wait rather than spend the bound on every hot reload.
        #[tokio::test(start_paused = true)]
        async fn a_closed_completion_signal_ends_the_wait() {
            let completion = RefreshCompletion::new();
            completion.close();

            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(
                &reloading(),
                &|| false,
                completion.any(),
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect("a signal that will never report again must end the wait");

            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "a closed signal must be recognised immediately, not at the bound"
            );
        }

        /// A `refresh_mode: changes` stream that never produces a ready envelope
        /// never reports a completion. Before #12862 this held the apply lock
        /// for the life of the process.
        #[tokio::test(start_paused = true)]
        async fn a_refresh_that_never_completes_gives_up_at_the_bound() {
            let (_recorder, waiter) = silent();
            let started = tokio::time::Instant::now();
            let err = await_hot_reload_initial_refresh(
                &reloading(),
                &|| false,
                waiter,
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect_err("a refresh that never completes must not wait forever");

            assert!(
                matches!(err, Error::HotReloadRefreshTimedOut { .. }),
                "expected the hot-reload bound to be reported, got: {err}"
            );
            assert_eq!(
                started.elapsed(),
                TIMEOUT,
                "the wait must last exactly the bound it was given"
            );
        }

        /// A completion landing between the loaded-check and the `select!` must
        /// still end the wait. The closure is the seam: it runs in exactly that
        /// window.
        #[tokio::test(start_paused = true)]
        async fn a_completion_racing_the_loaded_check_is_not_missed() {
            let completion = RefreshCompletion::new();
            let waiter = completion.any();
            let records_then_reports_unloaded = move || {
                completion.record_untriggered();
                false
            };

            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(
                &reloading(),
                &records_then_reports_unloaded,
                waiter,
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect("a completion racing the wait setup must end it, not be missed");

            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "a waiter must be released immediately, not at the bound"
            );
        }

        /// The bound and the completion can become ready together, and
        /// `select!` picks between ready branches at random. The table is loaded
        /// either way, so the backstop check must not let the bound discard it.
        #[tokio::test(start_paused = true)]
        async fn a_load_landing_at_the_bound_is_not_discarded() {
            // False for the pre-wait check, true for the backstop check: the
            // refresh completed while the wait was outstanding.
            let checks = AtomicUsize::new(0);
            let loaded = || checks.fetch_add(1, Ordering::SeqCst) >= 1;

            let (_recorder, waiter) = silent();
            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(
                &reloading(),
                &loaded,
                waiter,
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect("a load that lands at the bound must not discard the table");

            // The wait ran to the bound, and the table was accepted by the
            // backstop re-check after it: exactly the pre-wait check and one more.
            assert_eq!(started.elapsed(), TIMEOUT, "the wait must end at the bound");
            assert_eq!(
                checks.load(Ordering::SeqCst),
                2,
                "the pre-wait check and the backstop check after the bound"
            );
        }

        /// A one-shot load failure must not accept the unloaded table. Recording
        /// that failure as an ordinary completion would return `Ok` here.
        #[tokio::test(start_paused = true)]
        async fn a_terminal_failure_does_not_accept_an_unloaded_table() {
            let completion = RefreshCompletion::new();
            completion.record_terminal_failure(completion.issue());

            let started = tokio::time::Instant::now();
            let err = await_hot_reload_initial_refresh(
                &reloading(),
                &|| false,
                completion.any(),
                &CancellationToken::new(),
                TIMEOUT,
            )
            .await
            .expect_err("a failed one-shot load is not a loaded table");

            assert!(
                matches!(err, Error::HotReloadRefreshFailed { .. }),
                "expected a terminal refresh failure, got: {err}"
            );
            assert_eq!(
                started.elapsed(),
                Duration::ZERO,
                "a terminal failure must end the wait immediately, not spend the bound"
            );
        }

        /// Shutdown ends the wait without reporting a reload failure.
        #[tokio::test(start_paused = true)]
        async fn shutdown_ends_the_wait() {
            let token = CancellationToken::new();
            let cancel = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                cancel.cancel();
            });

            let (_recorder, waiter) = silent();
            let started = tokio::time::Instant::now();
            await_hot_reload_initial_refresh(&reloading(), &|| false, waiter, &token, TIMEOUT)
                .await
                .expect("a runtime shutting down is not a failed reload");

            assert!(
                started.elapsed() < TIMEOUT,
                "shutdown must not wait out the bound"
            );
        }
    }

    /// Regression test for #12339: a `time_column` the source schema does not
    /// have is a configuration error no retry can clear, so registration must
    /// report it as a permanent failure rather than letting `load_dataset`
    /// retry it for the life of the process.
    #[tokio::test]
    async fn a_dataset_configuration_error_fails_permanently() {
        register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;

        let mut dataset =
            spicepod::component::dataset::Dataset::new("schema_only:any", "missing_time_column");
        dataset.acceleration = Some(spicepod::acceleration::Acceleration {
            enabled: true,
            ..spicepod::acceleration::Acceleration::default()
        });
        dataset.time_column = Some("not_in_the_source_schema".to_string());

        let app = app::AppBuilder::new("permanent_configuration_failure")
            .with_dataset(dataset.clone())
            .build();
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let ds = DatasetBuilder::try_from(dataset)
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::clone(&runtime))
            .build()
            .expect("valid runtime dataset");

        let err = runtime
            .try_load_dataset_once(Arc::new(ds), BootstrapStatus::None, None)
            .await
            .expect_err("a missing time column should fail the load");

        assert!(
            matches!(err, Error::PermanentDatasetFailure { .. }),
            "expected a permanent failure, got: {err}"
        );
    }

    /// Regression test for #14918: every dataset's load-failure line goes through
    /// the runtime's one rate limiter, so the limiter has to be keyed on the
    /// dataset. A shared key would let the first dataset to fail suppress every
    /// other dataset's failure for the whole interval, leaving them in `Error`
    /// with no line naming them.
    #[test]
    fn each_failing_dataset_logs_its_own_load_failure() {
        let lines = crate::tracing_util::warn_lines_emitted_by(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("to build a test runtime")
                .block_on(async {
                    register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory))
                        .await;
                    let runtime = Arc::new(crate::Runtime::builder().build().await);
                    // The `_a` dataset fails a second time inside the interval in
                    // each loop, and must still log only once.
                    //
                    // A missing `time_column` is a permanent failure (`error_spaced!`).
                    for name in ["time_column_a", "time_column_b", "time_column_a"] {
                        let ds = accelerated_schema_only_dataset(&runtime, name, |dataset| {
                            dataset.time_column = Some("not_in_the_source_schema".to_string());
                        });
                        runtime
                            .try_load_dataset_once(ds, BootstrapStatus::None, None)
                            .await
                            .expect_err("a missing time column should fail the load");
                    }
                    // `refresh_mode: changes` over a source without a change stream
                    // is a retriable failure (`warn_spaced!`).
                    for name in ["changes_a", "changes_b", "changes_a"] {
                        let ds = accelerated_schema_only_dataset(&runtime, name, |dataset| {
                            if let Some(acceleration) = dataset.acceleration.as_mut() {
                                acceleration.refresh_mode =
                                    Some(spicepod::acceleration::RefreshMode::Changes);
                            }
                        });
                        runtime
                            .try_load_dataset_once(ds, BootstrapStatus::None, None)
                            .await
                            .expect_err(
                                "a changes load over a source without a change stream should fail",
                            );
                    }
                });
        });

        let failures_of = |name: &str| {
            lines
                .iter()
                .filter(|line| line.contains(&format!(" {name} ")))
                .count()
        };
        assert_eq!(
            ["time_column_a", "time_column_b", "changes_a", "changes_b"].map(failures_of),
            [1, 1, 1, 1],
            "each failing dataset must log its own failure, once per interval: {lines:#?}"
        );
    }

    /// A refused configuration is logged once, and that line is the one place
    /// its cause is reported: the answer to an OpenTelemetry export the dataset
    /// cannot store points there. So the rate limiter must not hold it back for
    /// another dataset's refusal with the same table name, nor for a retriable
    /// failure of the same dataset, inside the interval.
    #[test]
    fn each_refused_configuration_logs_its_refusal() {
        let lines = crate::tracing_util::warn_lines_emitted_by(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("to build a test runtime")
                .block_on(async {
                    register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory))
                        .await;
                    let runtime = Arc::new(crate::Runtime::builder().build().await);
                    // `write_mode: write_back` without `refresh_mode: changes` is
                    // refused before the load starts, for two datasets that share
                    // a table name, then for the first again, and for a dataset
                    // whose quoted name displays as the first's.
                    for name in [
                        "app.refused",
                        "audit.refused",
                        "app.refused",
                        "\"app.refused\"",
                    ] {
                        let ds = accelerated_schema_only_dataset(&runtime, name, |dataset| {
                            if let Some(acceleration) = dataset.acceleration.as_mut() {
                                acceleration.write_mode =
                                    spicepod::acceleration::WriteMode::WriteBack;
                                acceleration.refresh_mode =
                                    Some(spicepod::acceleration::RefreshMode::Full);
                            }
                        });
                        runtime
                            .try_load_dataset_once(ds, BootstrapStatus::None, None)
                            .await
                            .expect_err("write-back without its prerequisites should be refused");
                    }
                    // A retriable failure of one dataset, then a refusal of its
                    // next configuration.
                    let ds = accelerated_schema_only_dataset(&runtime, "edited", |dataset| {
                        if let Some(acceleration) = dataset.acceleration.as_mut() {
                            acceleration.refresh_mode =
                                Some(spicepod::acceleration::RefreshMode::Changes);
                        }
                    });
                    runtime
                        .try_load_dataset_once(ds, BootstrapStatus::None, None)
                        .await
                        .expect_err(
                            "a changes load over a source without a change stream should fail",
                        );
                    let ds = accelerated_schema_only_dataset(&runtime, "edited", |dataset| {
                        dataset.time_column = Some("not_in_the_source_schema".to_string());
                    });
                    runtime
                        .try_load_dataset_once(ds, BootstrapStatus::None, None)
                        .await
                        .expect_err("a missing time column should fail the load");
                });
        });

        let count = |needle: &str| lines.iter().filter(|line| line.contains(needle)).count();
        assert_eq!(
            [
                count("Refusing to load dataset app.refused. "),
                count("Refusing to load dataset audit.refused. "),
                count("Refusing to load dataset \"app.refused\". "),
                count("not_in_the_source_schema"),
            ],
            [1, 1, 1, 1],
            "each refused configuration must log its refusal, once per interval: {lines:#?}"
        );
    }

    /// An accelerated `schema_only` dataset named `name`, adjusted by `configure`.
    fn accelerated_schema_only_dataset(
        runtime: &Arc<crate::Runtime>,
        name: &str,
        configure: impl FnOnce(&mut spicepod::component::dataset::Dataset),
    ) -> Arc<Dataset> {
        let mut dataset = spicepod::component::dataset::Dataset::new("schema_only:any", name);
        dataset.acceleration = Some(spicepod::acceleration::Acceleration {
            enabled: true,
            ..spicepod::acceleration::Acceleration::default()
        });
        configure(&mut dataset);

        let app = app::AppBuilder::new(name)
            .with_dataset(dataset.clone())
            .build();
        Arc::new(
            DatasetBuilder::try_from(dataset)
                .expect("valid dataset builder")
                .with_app(Arc::new(app))
                .with_runtime(Arc::clone(runtime))
                .build()
                .expect("valid runtime dataset"),
        )
    }

    /// `access: read_write` over a source that only supports reads is a Spicepod
    /// mistake no retry clears: it fails the load once, naming
    /// `write_mode: acceleration`, instead of retrying for the life of the process.
    #[tokio::test]
    async fn a_read_write_dataset_over_a_read_only_source_fails_permanently() {
        register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;

        let mut dataset =
            spicepod::component::dataset::Dataset::new("schema_only:any", "read_only_source");
        dataset.access = spicepod::component::access::AccessMode::ReadWrite;
        dataset.acceleration = Some(spicepod::acceleration::Acceleration {
            enabled: true,
            ..spicepod::acceleration::Acceleration::default()
        });

        let app = app::AppBuilder::new("read_only_source")
            .with_dataset(dataset.clone())
            .build();
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let ds = DatasetBuilder::try_from(dataset)
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::clone(&runtime))
            .build()
            .expect("valid runtime dataset");

        let err = runtime
            .try_load_dataset_once(Arc::new(ds), BootstrapStatus::None, None)
            .await
            .expect_err("a read-only source should fail a read_write load");

        assert!(
            matches!(err, Error::PermanentDatasetFailure { .. }),
            "expected a permanent failure, got: {err}"
        );
        assert!(
            err.to_string()
                .contains("Set `acceleration.write_mode: acceleration`"),
            "{err}"
        );
    }

    /// A `from:` no build of the runtime can resolve is settled at parse time,
    /// so it must not be retried either.
    #[tokio::test]
    async fn an_unknown_connector_fails_permanently() {
        let dataset = spicepod::component::dataset::Dataset::new(
            "not_a_real_connector:any",
            "unknown_connector",
        );

        let app = app::AppBuilder::new("unknown_connector")
            .with_dataset(dataset.clone())
            .build();
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let ds = DatasetBuilder::try_from(dataset)
            .expect("valid dataset builder")
            .with_app(Arc::new(app))
            .with_runtime(Arc::clone(&runtime))
            .build()
            .expect("valid runtime dataset");

        let err = runtime
            .try_load_dataset_once(Arc::new(ds), BootstrapStatus::None, None)
            .await
            .expect_err("an unknown connector should fail the load");

        assert!(
            matches!(err, Error::PermanentDatasetFailure { .. }),
            "expected a permanent failure, got: {err}"
        );
    }

    /// These refusals are pure functions of the Spicepod, so retrying cannot
    /// change the answer. Left retriable they are retried for the life of the
    /// process — rebuilding the connector on every attempt — and the dataset
    /// never leaves `Initializing`.
    #[test]
    fn a_durable_write_back_configuration_refusal_is_permanent() {
        let with_retention = DurableWriteBackWithRetentionSnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
            retention_setting: "acceleration.retention_period".to_string(),
        }
        .build();
        let recreating_mode = DurableWriteBackRecreatingModeSnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
            mode: "file_create".to_string(),
        }
        .build();
        let pk_detection_off = crate::PkConflictDetectionDisabledSnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
            param: "cayenne_pk_conflict_detection",
            consequence: KeyedWrites::Changes.consequence(),
            advice: "Set 'cayenne_pk_conflict_detection' to 'auto', its default.",
        }
        .build();
        let undeclared_key = DurableWriteBackUndeclaredPrimaryKeySnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
        }
        .build();
        let unsupported_source = DurableWriteBackUnsupportedBySourceSnafu {
            dataset_name: "orders".to_string(),
            connector: "duckdb".to_string(),
        }
        .build();
        let prerequisites = DurableWriteBackPrerequisitesUnmetSnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
            missing: "acceleration.refresh_mode: changes".to_string(),
        }
        .build();
        let composite_key = DurableWriteBackCompositePrimaryKeySnafu {
            dataset_name: "orders".to_string(),
            connector: "postgres".to_string(),
            primary_key: "id, region".to_string(),
            pk_columns: 2_usize,
        }
        .build();

        for err in [
            &with_retention,
            &recreating_mode,
            &pk_detection_off,
            &composite_key,
            &undeclared_key,
            &prerequisites,
            &unsupported_source,
        ] {
            assert!(
                is_permanent_dataset_failure(err),
                "a configuration that cannot deliver an acknowledged write must not be retried: {err}"
            );
        }
    }

    #[test]
    fn a_contradictory_dataset_configuration_is_permanent() {
        let err = FullTextSearchRequiresAccelerationSnafu {
            dataset_name: "docs".to_string(),
        }
        .build();
        assert!(
            is_permanent_dataset_failure(&err),
            "full-text search without acceleration cannot resolve itself"
        );
        let err = crate::AccelerationWriteModeWithChangesSnafu {
            dataset_name: "orders".to_string(),
        }
        .build();
        assert!(
            is_permanent_dataset_failure(&err),
            "write_mode: acceleration with a change stream cannot resolve itself"
        );
    }

    /// The #12416 regression: `ConnectorParamsBuilder` validates parameters
    /// before the connector is built, so it raises `runtime_parameters::Error`
    /// rather than a `DataConnectorError`. The original downcast recognised only
    /// the latter, so a typo'd `one_of` value or a missing required parameter was
    /// classified transient and retried for the life of the process.
    #[test]
    fn a_dataset_parameter_validation_failure_is_permanent() {
        let source = runtime_parameters::Error::InvalidConfigurationNoSource {
            component: "dataset taxi_trips".to_string(),
            message: "'s3_auth' must be one of: public, key, iam_role. Found 'keys'.".to_string(),
        };
        let err = Error::UnableToInitializeDataConnector {
            source: Box::new(source),
        };
        assert!(
            is_permanent_dataset_failure(&err),
            "an out-of-vocabulary parameter value is a pure function of the Spicepod"
        );
    }

    /// Regression test for #14609: a source that is down when the dataset loads
    /// reports `UnableToConnectInvalidHostOrPort`, which must not be a permanent
    /// failure, so the dataset keeps retrying and recovers once the source is
    /// reachable. Rejected credentials and TLS failures are configuration errors and
    /// stay permanent.
    #[test]
    fn an_unreachable_source_stays_retriable_but_rejected_credentials_do_not() {
        let component = crate::dataconnector::ConnectorComponent::Dataset(Arc::new(
            crate::component::dataset::DatasetSpec::new(
                "postgres:public.orders",
                TableReference::bare("orders"),
            ),
        ));
        let boxed =
            |source: dataconnector::DataConnectorError| Error::UnableToInitializeDataConnector {
                source: Box::new(source),
            };

        let unreachable = boxed(
            dataconnector::DataConnectorError::UnableToConnectInvalidHostOrPort {
                dataconnector: "postgres".to_string(),
                connector_component: component.clone(),
                host: "db".to_string(),
                port: "5432".to_string(),
            },
        );
        assert!(
            !is_permanent_dataset_failure(&unreachable),
            "a source that cannot be reached right now must be retried: {unreachable}"
        );

        for configuration_error in [
            dataconnector::DataConnectorError::UnableToConnectInvalidUsernameOrPassword {
                dataconnector: "postgres".to_string(),
                connector_component: component.clone(),
            },
            dataconnector::DataConnectorError::UnableToConnectTlsError {
                dataconnector: "postgres".to_string(),
                connector_component: component,
            },
        ] {
            let err = boxed(configuration_error);
            assert!(
                is_permanent_dataset_failure(&err),
                "a credential or TLS misconfiguration must not be retried: {err}"
            );
        }
    }

    /// An error type neither downcast recognises must not be assumed permanent —
    /// failing open here would strand a dataset that would have recovered.
    #[test]
    fn an_unclassified_boxed_connector_error_stays_retriable() {
        let err = Error::UnableToInitializeDataConnector {
            source: "connection reset by peer".into(),
        };
        assert!(
            !is_permanent_dataset_failure(&err),
            "an unrecognised error is not evidence the configuration is wrong"
        );
    }

    #[test]
    fn only_configuration_errors_are_classified_permanent() {
        use crate::datafusion::Error as DfError;

        assert!(
            !DfError::UnsupportedRefreshCompleteForStream.is_retriable(),
            "a refresh setting the source cannot serve needs an operator to change it"
        );
        assert!(
            !DfError::SnapshotCreationBatchesShouldBePositive.is_retriable(),
            "an out-of-range Spicepod value needs an operator to change it"
        );
        assert!(
            DfError::TableAlreadyExists {}.is_retriable(),
            "an unclassified registration failure must keep retrying"
        );
        assert!(
            DfError::UnableToLockDataWriters {}.is_retriable(),
            "contention on an internal lock is transient"
        );
    }

    /// Installs a `MeterProvider` backed by a scrapable Prometheus registry, so the
    /// `datasets::LOAD_ERROR` counter this module writes can be read back.
    ///
    /// The metric statics are `LazyLock`s that bind to whichever provider is global
    /// when they are first touched, and that binding survives a later
    /// `set_meter_provider`. So this rewires the meter for the whole process and only
    /// the first caller in it wins -- keep it to a single test, and run that test in
    /// a process of its own (see `run_in_own_process`).
    fn install_prometheus_meter_provider() -> prometheus::Registry {
        let registry = prometheus::Registry::new();

        let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
            .with_resource(opentelemetry_sdk::Resource::builder().build())
            .with_reader(
                crate::prometheus_reader(registry.clone()).expect("to build the prometheus reader"),
            )
            .build();
        opentelemetry::global::set_meter_provider(provider);

        registry
    }

    /// Reads a counter's current value, treating "never incremented" as zero -- a
    /// counter that was never written does not appear among the gathered families.
    fn counter_value(registry: &prometheus::Registry, name: &str) -> f64 {
        registry
            .gather()
            .iter()
            .find(|family| {
                family.name() == name
                    && family.get_field_type() == prometheus::proto::MetricType::COUNTER
            })
            .and_then(|family| family.get_metric().first())
            .map_or(0.0, |metric| metric.get_counter().value())
    }

    /// A `DataAccelerator` that records whether the runtime ever asked it to
    /// initialize. `init` is where a `mode: file_create` accelerator is dropped,
    /// so "was `init` called" is the same question as "was the accelerator, and
    /// the markers beside it, destroyed".
    #[derive(Debug, Default)]
    struct RecordingAccelerator {
        initialized: std::sync::atomic::AtomicBool,
    }

    impl RecordingAccelerator {
        fn was_initialized(&self) -> bool {
            self.initialized.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl data_accelerator_api::DataAccelerator for RecordingAccelerator {
        async fn stored_replica_table(
            &self,
            _source: &dyn runtime_acceleration::AccelerationSource,
            _declared_from: &str,
        ) -> std::result::Result<StoredReplicaTable, StoredReplicaTableError> {
            Err(StoredReplicaTableError::Unsupported)
        }

        fn supports_scan_replanning(
            &self,
            _provider: &dyn datafusion::catalog::TableProvider,
        ) -> bool {
            false
        }

        fn ddl_handler(&self) -> Arc<dyn datafusion_ddl::CatalogDdlHandler> {
            data_accelerator_api::DataAccelerator::ddl_handler(
                &accelerator_cayenne::CayenneAccelerator::default(),
            )
        }
        fn dml_handler(
            &self,
            catalog: &'static str,
            schema: &'static str,
        ) -> Arc<dyn datafusion_dml::CatalogDmlHandler> {
            data_accelerator_api::DataAccelerator::dml_handler(
                &accelerator_cayenne::CayenneAccelerator::default(),
                catalog,
                schema,
            )
        }
        async fn merge_input(
            &self,
            _session: &datafusion::execution::SessionState,
            _default_catalog: &str,
            _default_schema: &str,
            _target_table: &TableReference,
            _source_table: &TableReference,
            _target_qualifier: &str,
            _source_qualifier: &str,
            _on_keys: &[(String, String)],
            _assignment_sql: &[(String, String)],
        ) -> datafusion::error::Result<data_accelerator_api::LocalMergePlanInput> {
            Err(data_accelerator_api::planning::engine_unavailable(
                "open a catalog",
            ))
        }
        fn install_logical_rules(
            &self,
            _rules: &mut Vec<Arc<dyn datafusion::optimizer::OptimizerRule + Send + Sync>>,
            _flags: data_accelerator_api::CayenneOptimizerRules,
            _cte: spicepod::component::runtime::CteMaterialization,
            _is_engine_table: Arc<
                dyn Fn(&dyn datafusion::catalog::TableProvider) -> bool + Send + Sync,
            >,
            _acceleration_read: data_accelerator_api::AccelerationReadLookup,
        ) {
        }
        fn install_physical_rules(
            &self,
            state: datafusion::execution::SessionStateBuilder,
            _flags: data_accelerator_api::CayenneOptimizerRules,
            _exact_join_filter_memory_limit: usize,
        ) -> datafusion::execution::SessionStateBuilder {
            state
        }
        fn extension_planners(
            &self,
        ) -> Vec<Arc<dyn datafusion::physical_planner::ExtensionPlanner + Send + Sync>> {
            Vec::new()
        }
        fn physical_codec(&self) -> Arc<dyn data_accelerator_api::EnginePhysicalCodec> {
            data_accelerator_api::DataAccelerator::physical_codec(
                &accelerator_cayenne::CayenneAccelerator::default(),
            )
        }
        fn prepare_append(&self, _batches: &[arrow::array::RecordBatch]) {}
        fn begin_transaction(&self) -> Arc<dyn data_accelerator_api::EngineTransaction> {
            data_accelerator_api::DataAccelerator::begin_transaction(
                &accelerator_cayenne::CayenneAccelerator::default(),
            )
        }
        async fn catalog_provider(
            &self,
            _: data_accelerator_api::catalog::CatalogProviderRequest,
        ) -> Result<
            Arc<dyn data_components::RefreshableCatalogProvider>,
            data_accelerator_api::store::BoxError,
        > {
            Err("test accelerator opens no catalogs".into())
        }
        fn distributed_ddl_handler(
            &self,
            registry: Arc<runtime_cluster::ExecutorRegistry>,
        ) -> Arc<dyn datafusion_ddl::CatalogDdlHandler> {
            data_accelerator_api::DataAccelerator::distributed_ddl_handler(
                &accelerator_cayenne::CayenneAccelerator::default(),
                registry,
            )
        }
        fn distributed_dml_handler(
            &self,
            registry: Arc<runtime_cluster::ExecutorRegistry>,
            io_runtime: Option<tokio::runtime::Handle>,
            partition_exprs: Arc<dyn data_accelerator_api::catalog::PartitionExprResolver>,
        ) -> Arc<dyn datafusion_dml::CatalogDmlHandler> {
            data_accelerator_api::DataAccelerator::distributed_dml_handler(
                &accelerator_cayenne::CayenneAccelerator::default(),
                registry,
                io_runtime,
                partition_exprs,
            )
        }
        async fn table_partition_expr(
            &self,
            _: &dyn datafusion::catalog::CatalogProvider,
            _: &str,
            _: &str,
        ) -> Option<Result<Option<String>, data_accelerator_api::catalog::PartitionMetadataReadError>>
        {
            None
        }
        fn with_optimizer_config(
            &self,
            config: datafusion::prelude::SessionConfig,
            _: data_accelerator_api::OptimizerConfigSettings,
        ) -> datafusion::prelude::SessionConfig {
            config
        }

        fn configure(&self, _: &data_accelerator_api::EngineConfig<'_>) {}
        fn install_budgets(&self, _: &data_accelerator_api::EngineBudgets) {}
        fn set_compaction_runtime(
            &self,
            _: tokio::runtime::Handle,
            _: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
        ) {
        }
        fn mem_tier_pool_account_bytes(&self) -> Option<usize> {
            None
        }
        fn update_mem_tier_total(&self, _: u64) {}
        fn begin_shutdown(&self) {}
        async fn drain(&self, _: std::time::Duration) -> data_accelerator_api::DrainOutcome {
            data_accelerator_api::DrainOutcome {
                drained: true,
                remaining: 0,
            }
        }
        fn in_flight_tasks(&self) -> usize {
            0
        }
        fn reset_shutdown(&self) {}
        fn record_query(
            &self,
            _: &mut dyn Iterator<Item = &datafusion::common::TableReference>,
            _: f64,
        ) {
        }

        async fn stored_data_is_shared(
            &self,
            _source: &dyn data_accelerator_api::AccelerationSource,
        ) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
            Ok(false)
        }

        async fn writer_role(
            &self,
            _source: &dyn data_accelerator_api::AccelerationSource,
        ) -> Option<data_accelerator_api::WriterRole> {
            // Only this instance writes this engine's accelerations.
            None
        }

        fn recreate_awaits_writer(
            &self,
            _source: &dyn data_accelerator_api::AccelerationSource,
        ) -> bool {
            false
        }

        fn executors_share(&self, _source: &dyn AccelerationSource) -> bool {
            false
        }

        async fn location_state(
            &self,
            _source: &dyn AccelerationSource,
        ) -> Vec<runtime_state_location::StateFeature> {
            Vec::new()
        }

        async fn shared_location_id(
            &self,
            _source: &dyn AccelerationSource,
        ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
            Ok(None)
        }

        // No other instance writes these accelerations.
        async fn release_writer_leases(&self) {}

        fn dataset_will_not_open(&self, _dataset: &TableReference) {}

        async fn declare_change_consumer(
            &self,
            _source: &dyn data_accelerator_api::AccelerationSource,
            _consumer: &str,
            _datasets: &[String],
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn create_external_table(
            &self,
            _cmd: datafusion::logical_expr::CreateExternalTable,
            _source: Option<&dyn AccelerationSource>,
            _partition_by: Vec<runtime_table_partition::expression::PartitionedBy>,
            _runtime_env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
        ) -> std::result::Result<
            Arc<dyn datafusion::datasource::TableProvider>,
            Box<dyn std::error::Error + Send + Sync>,
        > {
            Err("the test accelerator creates no table".into())
        }

        fn name(&self) -> &'static str {
            "recording"
        }

        fn prefix(&self) -> &'static str {
            "recording"
        }

        fn parameters(&self) -> &'static [runtime_parameters::ParameterSpec] {
            &[]
        }

        async fn init(
            &self,
            _source: &dyn AccelerationSource,
        ) -> std::result::Result<BootstrapStatus, Box<dyn std::error::Error + Send + Sync>>
        {
            self.initialized
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(BootstrapStatus::none())
        }

        async fn sidecar(
            &self,
            _source: &dyn AccelerationSource,
            _open_option: runtime_acceleration::sidecar::OpenOption,
        ) -> std::result::Result<
            Arc<dyn runtime_acceleration::sidecar::AcceleratorSidecar>,
            runtime_checkpoint_api::CheckpointError,
        > {
            Err(runtime_acceleration::sidecar::unsupported_sidecar(
                "recording",
                "checkpoint",
            ))
        }
    }

    /// A runtime whose Cayenne engine is the recording accelerator, so a test can
    /// ask whether the runtime tried to initialize it.
    async fn runtime_with_recording_accelerator() -> (Arc<crate::Runtime>, Arc<RecordingAccelerator>)
    {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let accelerator = Arc::new(RecordingAccelerator::default());
        runtime
            .accelerator_engine_registry
            .register_accelerator_engine(
                runtime_acceleration::Engine::Cayenne,
                Arc::clone(&accelerator) as Arc<dyn data_accelerator_api::DataAccelerator>,
            )
            .await;
        (runtime, accelerator)
    }

    /// A durable-write-back dataset on `mode`. On `file_create` this is the
    /// configuration whose accelerator `init` would drop, taking the undelivered
    /// markers with it; on `file` it is the supported one, and the control that
    /// proves `init` is reachable at all.
    fn write_back_dataset_on_mode(
        runtime: &Arc<crate::Runtime>,
        mode: spicepod::acceleration::Mode,
    ) -> Arc<Dataset> {
        dataset_with_acceleration(
            runtime,
            spicepod::acceleration::Acceleration {
                mode: Some(mode),
                ..durable_write_back_acceleration()
            },
        )
    }

    /// The refusal has to land before `DataAccelerator::init`, not after it.
    /// `init` is where `mode: file_create` drops the Cayenne table, and dropping
    /// it deletes `cayenne_pending_write_back` — so a gate that runs afterwards
    /// reports a loss it existed to prevent. This is the startup path.
    #[tokio::test]
    async fn a_refused_write_back_dataset_never_initializes_its_accelerator() {
        let (runtime, accelerator) = runtime_with_recording_accelerator().await;

        let refused =
            write_back_dataset_on_mode(&runtime, spicepod::acceleration::Mode::FileCreate);
        let results = runtime
            .initialize_datasets_accelerators(std::slice::from_ref(&refused))
            .await;

        assert!(
            results
                .get(&refused.name)
                .is_some_and(std::result::Result::is_err),
            "the dataset must be refused rather than initialized"
        );
        assert!(
            !accelerator.was_initialized(),
            "init would have dropped the accelerator and every marker beside it"
        );

        // The control: the same dataset on the one mode that can hold an
        // undelivered write does reach `init`. Without this the assertion above
        // would also pass if nothing ever called `init`.
        let allowed = write_back_dataset_on_mode(&runtime, spicepod::acceleration::Mode::File);
        let results = runtime
            .initialize_datasets_accelerators(std::slice::from_ref(&allowed))
            .await;
        assert!(
            results
                .get(&allowed.name)
                .is_some_and(std::result::Result::is_ok),
            "a supported configuration must still initialize"
        );
        assert!(
            accelerator.was_initialized(),
            "so `init` is reachable, and the refusal above is what stopped it"
        );
    }

    /// The same guard on the reload entry, exercised directly. `apply_dataset_diff`
    /// preflights before it reaches `update_dataset`, so this pins the
    /// defense-in-depth check rather than a live hole: both of `update_dataset`'s
    /// branches mutate accelerator state, so a future caller that arrives without
    /// having preflighted must still be stopped here.
    #[tokio::test]
    async fn a_refused_write_back_dataset_is_not_reloaded() {
        let (runtime, accelerator) = runtime_with_recording_accelerator().await;

        let ds = write_back_dataset_on_mode(&runtime, spicepod::acceleration::Mode::FileCreate);
        let registered_before = runtime.df.get_table(&ds.name).await.is_some();

        Arc::clone(&runtime)
            .update_dataset_with_bootstrap(Arc::clone(&ds), BootstrapStatus::None.into())
            .await;

        // The reload's own refusal, not a later failure: `update_dataset` sets
        // `Refreshing` and starts building a connector as its first act, so the
        // mode named in the status is what proves it stopped before that.
        let status = runtime
            .status
            .get_dataset_status(&ds.name)
            .expect("the refused reload reports a status");
        let runtime_status::ComponentStatus::Error(Some(message)) = status else {
            panic!("a refused reload must report an error status, got {status:?}");
        };
        assert!(
            message.contains("file_create"),
            "the status must name the refused mode rather than a downstream failure: {message}"
        );
        assert!(
            !accelerator.was_initialized(),
            "and nothing initialized the accelerator"
        );
        assert_eq!(
            runtime.df.get_table(&ds.name).await.is_some(),
            registered_before,
            "leaving whatever was registered exactly as it was"
        );
    }

    /// A reload marks the results-cache table clock for the dataset it reloads.
    ///
    /// The reload replaces what the dataset reads, so a result read from its previous
    /// contents must stop being served, and a query that planned against the
    /// previous registration must not store the result it reads. Both of those are
    /// decided by that mark: `tables_changed_since` reads it on every hit, and
    /// `tables_changed_since` reads it before a result is stored. Clearing the cached
    /// plans alone does not prevent reuse of cached results.
    #[tokio::test]
    async fn updating_a_dataset_invalidates_the_results_cached_from_it() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let ds = unloadable_dataset(&runtime);
        let provider = runtime
            .df
            .results_cache_provider()
            .expect("the results cache is enabled by default");

        let tables = std::collections::HashSet::from([ds.name.clone()]);
        let read_started_at = std::time::Instant::now();
        assert!(
            !provider.tables_changed_since(&tables, read_started_at),
            "nothing has changed this dataset yet"
        );

        // This dataset's connector cannot be built, so the reload fails after the
        // point that must invalidate: what the assertion below pins is that the
        // invalidation happens before the reload touches the registration at all.
        Arc::clone(&runtime)
            .update_dataset_with_bootstrap(Arc::clone(&ds), BootstrapStatus::None.into())
            .await;

        assert!(
            provider.tables_changed_since(&tables, read_started_at),
            "a reload must mark the table, or results read from the dataset's previous contents \
             stay servable as fresh until item_ttl expires"
        );
    }

    /// A connector whose construction blocks until the test releases it, so a
    /// reload can be held open between the mark at its start and the replacement
    /// at its end.
    struct GatedConnectorFactory {
        gate: Arc<tokio::sync::Semaphore>,
    }

    impl DataConnectorFactory for GatedConnectorFactory {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn create<'a>(
            &'a self,
            _params: ConnectorParams,
            _context: &'a dyn crate::dataconnector::ConnectorContext,
        ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
            let gate = Arc::clone(&self.gate);
            Box::pin(async move {
                let _permit = gate
                    .acquire()
                    .await
                    .expect("the test releases the gate before awaiting the reload");
                Ok(Arc::new(SchemaOnlyConnector) as Arc<dyn DataConnector>)
            })
        }

        fn prefix(&self) -> &'static str {
            "gated_reload"
        }

        fn parameters(&self) -> &'static [ParameterSpec] {
            &[]
        }
    }

    /// The reload marks the table again once the registration has been replaced.
    ///
    /// The mark at the start of `update_dataset` cannot cover a query that begins
    /// *after* it: that query reads the registration still being replaced and
    /// finishes with a `read_started_at` later than the mark, so
    /// `tables_changed_since` accepts its result and the cache serves the
    /// dataset's previous contents as fresh until `item_ttl`.
    ///
    /// The instant this asserts from is therefore taken while the reload is
    /// parked inside connector construction, after the first mark has already
    /// landed — which is what makes it fail when only that first mark exists.
    #[tokio::test]
    async fn a_dataset_reload_marks_the_table_again_once_it_has_been_replaced() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        register_connector_factory(
            "gated_reload",
            Arc::new(GatedConnectorFactory {
                gate: Arc::clone(&gate),
            }),
        )
        .await;

        let spec = spicepod::component::dataset::Dataset::new("gated_reload:any", "replaced");
        let app = app::AppBuilder::new("reload_marks_at_replacement")
            .with_dataset(spec.clone())
            .build();
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let ds = Arc::new(
            DatasetBuilder::try_from(spec)
                .expect("valid dataset builder")
                .with_app(Arc::new(app))
                .with_runtime(Arc::clone(&runtime))
                .build()
                .expect("valid runtime dataset"),
        );
        let provider = runtime
            .df
            .results_cache_provider()
            .expect("the results cache is enabled by default");
        let tables = std::collections::HashSet::from([ds.name.clone()]);

        let before_the_reload = std::time::Instant::now();
        let reload = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let ds = Arc::clone(&ds);
            async move {
                runtime
                    .update_dataset_with_bootstrap(ds, BootstrapStatus::None.into())
                    .await
            }
        });

        // The reload is now parked in connector construction, with its first mark
        // already recorded.
        assert!(
            test_framework::utils::wait_until_true(Duration::from_secs(30), || {
                let provider = Arc::clone(&provider);
                let tables = tables.clone();
                async move { provider.tables_changed_since(&tables, before_the_reload) }
            })
            .await,
            "the reload must mark the table before it builds the connector"
        );

        // Stands in for a query that starts here, reads the registration being
        // replaced, and stores its result: only a mark from the replacement is
        // later than this instant.
        let read_started_mid_reload = std::time::Instant::now();
        gate.add_permits(1);
        reload.await.expect("the reload task should not panic");

        assert!(
            provider.tables_changed_since(&tables, read_started_mid_reload),
            "the replacement must mark the table too, or a result read from the previous \
             registration after the reload started is stored and served as fresh"
        );
    }

    /// A dataset whose `from:` names no registered connector, so building its
    /// connector always fails.
    fn unloadable_dataset(runtime: &Arc<crate::Runtime>) -> Arc<Dataset> {
        let spec =
            spicepod::component::dataset::Dataset::new("not_a_real_connector:any", "reported_once");
        let app = app::AppBuilder::new("single_load_error_report")
            .with_dataset(spec.clone())
            .build();

        Arc::new(
            DatasetBuilder::try_from(spec)
                .expect("valid dataset builder")
                .with_app(Arc::new(app))
                .with_runtime(Arc::clone(runtime))
                .build()
                .expect("valid runtime dataset"),
        )
    }

    /// Regression test for #12365: `load_dataset_connector` reports a connector
    /// failure -- component status, `LOAD_ERROR`, and a log line -- and its caller
    /// then reported the very same error again, so one unloadable dataset advanced
    /// `dataset_load_errors` by 2 per attempt instead of 1.
    ///
    /// The teardown half is asserted in the same test on purpose: installing the
    /// meter provider rewires the process, so only one test per binary can do it.
    /// Deleting the caller's block also deleted the `is_shutdown()` guard around it,
    /// and that guard only ever suppressed the duplicate -- the callee counted
    /// regardless -- so a failure during teardown counted exactly one before this
    /// change and must still count exactly one.
    ///
    /// It runs in a process of its own (regression test for #13085): under
    /// `cargo test` the sibling tests share this process, so `LOAD_ERROR` could be
    /// bound to the no-op provider before this test installed its own (reading 0),
    /// or, once bound, siblings that fail a load on purpose add to the same
    /// unlabeled counter inside this test's window (reading 3 or 4).
    #[test]
    fn a_dataset_connector_failure_counts_one_load_error() {
        if run_in_own_process("a_dataset_connector_failure_counts_one_load_error") {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("to build a test runtime")
                .block_on(assert_a_dataset_connector_failure_counts_one_load_error());
        }
    }

    /// Set on the child process `run_in_own_process` spawns.
    const OWN_PROCESS_ENV: &str = "SPICE_RUNTIME_TEST_OWN_PROCESS";

    /// Re-runs the test `name` (in this module) alone in a fresh process of this
    /// test binary and asserts it passed there. Returns `true` only inside that
    /// child, where the caller runs the test body; returns `false` in the parent
    /// once the child has passed.
    fn run_in_own_process(name: &str) -> bool {
        if std::env::var_os(OWN_PROCESS_ENV).is_some() {
            return true;
        }

        // libtest names tests by module path without the crate name.
        let module = module_path!()
            .split_once("::")
            .map_or(module_path!(), |(_, module)| module);
        let test = format!("{module}::{name}");
        let output =
            std::process::Command::new(std::env::current_exe().expect("to locate the test binary"))
                .args([test.as_str(), "--exact"])
                .env(OWN_PROCESS_ENV, "1")
                .output()
                .expect("to run the test binary");

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && stdout.contains("test result: ok. 1 passed"),
            "{test} failed in its own process ({}):\nstdout:\n{stdout}\nstderr:\n{stderr}",
            output.status
        );
        false
    }

    async fn assert_a_dataset_connector_failure_counts_one_load_error() {
        let registry = install_prometheus_meter_provider();
        let runtime = Arc::new(crate::Runtime::builder().build().await);

        let before = counter_value(&registry, "dataset_load_errors");
        runtime
            .try_load_dataset_once(unloadable_dataset(&runtime), BootstrapStatus::None, None)
            .await
            .expect_err("a connector that cannot be created must fail the load");
        let counted = counter_value(&registry, "dataset_load_errors") - before;

        assert!(
            (counted - 1.0).abs() < f64::EPSILON,
            "one failure must be counted once, not once per reporting site; counted {counted}"
        );

        runtime.status.mark_shutdown();

        let before = counter_value(&registry, "dataset_load_errors");
        runtime
            .try_load_dataset_once(unloadable_dataset(&runtime), BootstrapStatus::None, None)
            .await
            .expect_err("a connector that cannot be created must fail the load");
        let counted = counter_value(&registry, "dataset_load_errors") - before;

        assert!(
            (counted - 1.0).abs() < f64::EPSILON,
            "teardown counted one load error before this change; counted {counted}"
        );
    }

    /// A dataset performing its first load reports `Refreshing`, exactly like one
    /// refreshing data it already holds; the registry's ever-ready record is what
    /// tells them apart, so the summary counts the first as loading and the second
    /// as ready, and stays unsettled while the first load is in flight.
    /// Regression test for #13974.
    #[test]
    fn a_first_load_counts_as_loading_and_a_refresh_of_loaded_data_as_ready() {
        let registry = status::RuntimeStatus::new();
        let first_load = TableReference::bare("first_load");
        let refreshing = TableReference::bare("refreshing");
        registry.update_dataset(&first_load, status::ComponentStatus::Initializing);
        registry.update_dataset(&first_load, status::ComponentStatus::Refreshing);
        registry.update_dataset(&refreshing, status::ComponentStatus::Ready);
        registry.update_dataset(&refreshing, status::ComponentStatus::Refreshing);

        let summarize = || {
            DatasetLoadSummary::from_statuses(&registry.get_dataset_statuses(), |dataset| {
                registry.has_dataset_ever_been_ready(dataset)
            })
        };

        let during_first_load = summarize();
        assert_eq!(
            during_first_load,
            DatasetLoadSummary {
                ready: 1,
                unhealthy: 0,
                loading: 1,
                total: 2,
            }
        );
        assert!(
            !during_first_load.is_settled(),
            "a first load in flight keeps the sampler alive"
        );
        assert_eq!(
            during_first_load.log_line(30),
            "Dataset load summary (after 30s): 1/2 ready, 0 unhealthy, 1 still initializing."
        );

        registry.update_dataset(&first_load, status::ComponentStatus::Ready);
        let after_first_load = summarize();
        assert_eq!((after_first_load.ready, after_first_load.loading), (2, 0));
        assert!(after_first_load.is_settled());
    }

    #[test]
    fn the_summary_settles_once_nothing_is_loading() {
        let mut statuses = HashMap::from([
            (
                TableReference::bare("ready"),
                status::ComponentStatus::Ready,
            ),
            (
                TableReference::bare("failed"),
                status::ComponentStatus::error_with_message("connection refused"),
            ),
            (
                TableReference::bare("disabled"),
                status::ComponentStatus::Disabled,
            ),
            (
                TableReference::bare("not_loaded"),
                status::ComponentStatus::NotLoaded,
            ),
            (
                TableReference::bare("shutting_down"),
                status::ComponentStatus::ShuttingDown,
            ),
        ]);

        let summary = DatasetLoadSummary::from_statuses(&statuses, |_| false);
        assert_eq!(
            summary,
            DatasetLoadSummary {
                ready: 1,
                unhealthy: 1,
                loading: 0,
                total: 5,
            }
        );
        assert!(summary.is_settled());

        statuses.insert(
            TableReference::bare("waiting"),
            status::ComponentStatus::Initializing,
        );
        let summary = DatasetLoadSummary::from_statuses(&statuses, |_| false);
        assert_eq!(summary.loading, 1);
        assert!(
            !summary.is_settled(),
            "an Initializing dataset keeps the sampler alive"
        );
    }

    /// Every `acceleration.ready_state` deprecation line emitted while `f` runs. Synchronous
    /// callers only — `get_valid_datasets` and `get_valid_views` log on the caller's thread.
    fn ready_state_deprecation_lines(f: impl FnOnce()) -> Vec<String> {
        crate::tracing_util::warn_lines_emitted_by(f)
            .into_iter()
            .filter(|line| line.contains("sets `acceleration.ready_state`"))
            .collect()
    }

    /// One dataset and one view, both setting the deprecated key, plus a dataset that does not.
    fn app_with_deprecated_ready_state() -> Arc<app::App> {
        #[expect(deprecated)]
        let acceleration = spicepod::acceleration::Acceleration {
            ready_state: Some(spicepod::component::dataset::ReadyState::OnRegistration),
            ..spicepod::acceleration::Acceleration::default()
        };

        let mut trips = spicepod::component::dataset::Dataset::new("test:source", "trips");
        trips.acceleration = Some(acceleration.clone());

        let mut trips_vw = spicepod::component::view::View::new("trips_vw".to_string());
        trips_vw.sql = Some("SELECT 1".to_string());
        trips_vw.acceleration = Some(acceleration);

        let mut current = spicepod::component::dataset::Dataset::new("test:source", "current");
        current.acceleration = Some(spicepod::acceleration::Acceleration::default());

        Arc::new(
            app::AppBuilder::new("deprecated_ready_state")
                .with_dataset(trips)
                .with_dataset(current)
                .with_view(trips_vw)
                .build(),
        )
    }

    /// Regression test for #13749: the deprecation notice prints exactly once per component,
    /// from the load path, and never from a read — not once per `get_valid_*` call.
    #[tokio::test]
    async fn the_ready_state_deprecation_is_reported_once_per_component_and_only_on_load() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let app = app_with_deprecated_ready_state();

        let on_dataset_load = ready_state_deprecation_lines(|| {
            let loaded = Arc::clone(&runtime).get_valid_datasets(&app, LogErrors(true));
            assert_eq!(loaded.len(), 2, "both datasets must build");
        });
        assert_eq!(
            on_dataset_load.len(),
            1,
            "one dataset sets the key, so one line — not one per conversion, and none for the \
             dataset that does not set it: {on_dataset_load:?}"
        );
        assert!(
            on_dataset_load[0].contains("Dataset 'trips'"),
            "the line names the component that set the key: {on_dataset_load:?}"
        );

        // `get_valid_views` also rebuilds every dataset (with `LogErrors(false)`) to check for
        // name collisions, so this is where the dataset's line used to reappear.
        let on_view_load = ready_state_deprecation_lines(|| {
            let loaded = Arc::clone(&runtime).get_valid_views(&app, LogErrors(true));
            assert_eq!(loaded.len(), 1, "the view must build");
        });
        assert_eq!(
            on_view_load.len(),
            1,
            "loading the views reports the view's key once and the datasets' not at all: \
             {on_view_load:?}"
        );
        assert!(
            on_view_load[0].contains("View 'trips_vw'"),
            "the line names the view: {on_view_load:?}"
        );

        // A read — `GET /v1/datasets`, `initialized_sources()`, the hot-reload comparison —
        // says so with `LogErrors(false)`, and must not warn: these are the callers that
        // multiplied the line.
        let on_read = ready_state_deprecation_lines(|| {
            let datasets = Arc::clone(&runtime).get_valid_datasets(&app, LogErrors(false));
            let views = Arc::clone(&runtime).get_valid_views(&app, LogErrors(false));
            assert_eq!((datasets.len(), views.len()), (2, 1));
        });
        assert!(
            on_read.is_empty(),
            "a read must not emit the deprecation notice: {on_read:?}"
        );
    }

    /// Build the runtime datasets of `specs` the way `get_valid_datasets` does.
    fn datasets_of(
        runtime: &Arc<crate::Runtime>,
        specs: &[spicepod::component::dataset::Dataset],
    ) -> Vec<Arc<Dataset>> {
        let app = Arc::new(
            specs
                .iter()
                .cloned()
                .fold(app::AppBuilder::new("localpod_dependents"), |b, ds| {
                    b.with_dataset(ds)
                })
                .build(),
        );
        specs
            .iter()
            .map(|spec| {
                Arc::new(
                    DatasetBuilder::try_from(spec.clone())
                        .expect("valid dataset builder")
                        .with_app(Arc::clone(&app))
                        .with_runtime(Arc::clone(runtime))
                        .build()
                        .expect("valid runtime dataset"),
                )
            })
            .collect()
    }

    fn names(datasets: &[Arc<Dataset>]) -> Vec<String> {
        datasets.iter().map(|ds| ds.name.to_string()).collect()
    }

    /// A `localpod` dataset reloads whenever the dataset it reads through does — through any
    /// depth of `localpod` chaining, and however its parent is spelled — and after it, whatever
    /// order the spicepod lists them in.
    /// Regression test for <https://github.com/spiceai/spiceai/issues/3288>.
    #[tokio::test]
    async fn localpod_dependents_reload_after_their_parent() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let all = datasets_of(
            &runtime,
            &[
                // The grandchild is listed first, so the order below is the function's. The
                // parents are spelled with the default schema and catalog: a `localpod` path
                // is resolved the way the query engine resolves it, not compared as text.
                spicepod::component::dataset::Dataset::new("localpod:public.child", "grandchild"),
                spicepod::component::dataset::Dataset::new("localpod:spice.public.parent", "child"),
                spicepod::component::dataset::Dataset::new("file:data.csv", "parent"),
                spicepod::component::dataset::Dataset::new("localpod:other", "other_child"),
                spicepod::component::dataset::Dataset::new("file:other.csv", "other"),
            ],
        );
        let parent = Arc::clone(&all[2]);

        let reloading = with_localpod_dependents(vec![parent], &all);
        assert_eq!(
            names(&reloading),
            ["parent", "child", "grandchild"],
            "the parent's whole localpod chain reloads, parents first; unrelated datasets do not"
        );

        // A changed child reloads alone: its parent is untouched.
        let reloading = with_localpod_dependents(vec![Arc::clone(&all[1])], &all);
        assert_eq!(names(&reloading), ["child", "grandchild"]);

        // Nothing changed, nothing reloads.
        assert_eq!(
            with_localpod_dependents(vec![], &all),
            [] as [Arc<Dataset>; 0]
        );
    }

    /// Two `localpod` datasets reading through each other can never load; the ordering walk
    /// must still terminate.
    #[tokio::test]
    async fn localpod_dependents_ordering_tolerates_a_cycle() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let all = datasets_of(
            &runtime,
            &[
                spicepod::component::dataset::Dataset::new("localpod:b", "a"),
                spicepod::component::dataset::Dataset::new("localpod:a", "b"),
            ],
        );
        let reloading = with_localpod_dependents(vec![Arc::clone(&all[0])], &all);
        assert_eq!(
            reloading.len(),
            2,
            "both datasets of the cycle are selected"
        );
    }

    /// #14251: deregistering the table is not what stops it being read. A cached logical
    /// plan holds the `TableSource` it was planned against, so a query executed before the
    /// removal keeps answering from the retired provider, while a *new* query correctly
    /// fails to plan and `information_schema.tables` no longer lists the dataset.
    ///
    /// Scope: this asserts the cached plan, and nothing about memory. The reproduction on
    /// #14251 shows a query-pool reservation still held after both caches are cleared, so
    /// some other holder keeps it; this test's empty `MemTable` reserves nothing and could
    /// not tell either way.
    ///
    /// Before the fix this read `Some(1)`: `update_dataset` and `remove_view` both discard
    /// cached plans, and the removal arm was the one that did not.
    #[tokio::test]
    async fn removing_a_dataset_discards_cached_plans() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let name = TableReference::bare("removed_ds");
        runtime
            .df
            .ctx
            .register_table(name.clone(), empty_table())
            .expect("the table registers");

        runtime
            .df
            .cache_one_plan("SELECT id FROM removed_ds")
            .await
            .expect("the query plans while the dataset is registered");
        assert_eq!(runtime.df.cached_plan_count().await, Some(1));

        Arc::clone(&runtime)
            .apply_dataset_diff(&app_with_datasets(&["removed_ds"]), &app_with_datasets(&[]))
            .await;

        assert!(
            !runtime.df.table_exists(&name),
            "the premise: the dataset really was unloaded"
        );
        assert_eq!(
            runtime.df.cached_plan_count().await,
            Some(0),
            "a plan cached over the removed dataset still resolves through its retired provider, so an already-executed query keeps answering from a dataset the catalog no longer lists"
        );

        // What the operator actually observes. Going back through the same cache key is the
        // whole defect: on `trunk` this returns the stale plan and the query answers rows,
        // which is why asserting only on the count above would be a weaker claim than the
        // issue makes.
        let replanned = runtime.df.cache_one_plan("SELECT id FROM removed_ds").await;
        let err = replanned.expect_err(
            "the previously executed SQL must be replanned against the catalog, which no longer has the dataset",
        );
        assert!(
            err.to_string().contains("removed_ds"),
            "and it must fail for the reason a new query fails — table not found: {err}"
        );
    }

    /// The premise the test above rests on: the discard belongs to the *removal*, not to
    /// applying a diff. Were `apply_dataset_diff` to clear unconditionally, the assertion
    /// above would hold for a reason that has nothing to do with `remove_dataset`.
    #[tokio::test]
    async fn an_apply_that_removes_no_dataset_keeps_cached_plans() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        runtime
            .df
            .cache_one_plan("SELECT 1")
            .await
            .expect("SELECT 1 should plan");

        Arc::clone(&runtime)
            .apply_dataset_diff(&app_with_datasets(&[]), &app_with_datasets(&[]))
            .await;

        assert_eq!(runtime.df.cached_plan_count().await, Some(1));
    }

    /// The warning is the only account an operator gets of why a dataset that is gone keeps
    /// answering, so it has to say *that*, not that the dataset "is updating" — which is what
    /// the one shared message said before the unload path had its own.
    #[test]
    fn a_failed_unload_invalidation_says_the_dataset_keeps_answering() {
        let dataset = TableReference::partial("public", "orders");
        let unload = cache_invalidation_warning(
            &dataset,
            CacheInvalidation::Unload,
            &"cache backend unavailable",
        );
        assert!(
            unload.contains("'public.orders'"),
            "the dataset is named, and quoted so an empty or word-like name survives: {unload}"
        );
        assert!(
            unload.contains("unloaded"),
            "an operator reading this must not be told the dataset is updating: {unload}"
        );
        assert!(
            unload.contains("cache backend unavailable"),
            "the cause is carried: {unload}"
        );
        assert!(!unload.contains('\n'), "one log line: {unload}");

        let reload = cache_invalidation_warning(
            &dataset,
            CacheInvalidation::Reload,
            &"cache backend unavailable",
        );
        assert!(
            reload.contains("is updating") && reload.contains("previous contents"),
            "the reload wording is unchanged, so an operator's existing alert keeps matching: {reload}"
        );
    }

    /// A dataset fixes its embedding model's vector size and chunker when it loads, so a change
    /// to the model reloads every dataset that embeds with it, and no other dataset.
    #[tokio::test]
    async fn a_change_to_an_embedding_model_reloads_the_datasets_that_use_it() {
        let runtime = Arc::new(crate::Runtime::builder().build().await);
        let app = |endpoint: &str| {
            let embedded = |name: &str| {
                serde_json::from_value::<spicepod::component::dataset::Dataset>(serde_json::json!({
                    "from": "file:docs.csv",
                    "name": name,
                    "columns": [{"name": "body", "embeddings": [{"from": "e"}]}],
                }))
                .expect("a valid dataset")
            };
            Arc::new(
                app::AppBuilder::new("embedding_dependents")
                    .with_embedding(
                        serde_json::from_value(serde_json::json!({
                            "name": "e",
                            "from": "openai:text-embedding-3-small",
                            "params": {"endpoint": endpoint},
                        }))
                        .expect("a valid embedding model"),
                    )
                    .with_dataset(embedded("docs"))
                    .with_dataset(embedded("notes"))
                    .with_dataset(spicepod_dataset("file:plain.csv", "plain"))
                    .build(),
            )
        };
        let reloaded = |set: HashSet<ResolvedTableReference>| {
            let mut names: Vec<String> = set.iter().map(|t| t.table.to_string()).collect();
            names.sort();
            names
        };

        let unchanged = Arc::clone(&runtime)
            .apply_dataset_diff(&app("http://a"), &app("http://a"))
            .await;
        assert_eq!(reloaded(unchanged), [] as [String; 0]);

        let changed = Arc::clone(&runtime)
            .apply_dataset_diff(&app("http://a"), &app("http://b"))
            .await;
        assert_eq!(reloaded(changed), ["docs", "notes"]);
    }

    /// An app declaring `names` as `file:` datasets. The `from` never has to resolve: the
    /// removal arm reads only which names left the app.
    fn app_with_datasets(names: &[&str]) -> Arc<App> {
        let mut builder = app::AppBuilder::new("dataset_removal");
        for name in names {
            builder = builder.with_dataset(spicepod_dataset("file:data.csv", name));
        }
        Arc::new(builder.build())
    }

    /// A dataset whose shared acceleration is opened again for a change of writer.
    mod writer_change_reload {
        use super::*;
        use crate::datafusion::WriterRoleChange;
        use crate::init::dataset_initialization::tests::{
            FlakyInitAccelerator, Takeover, TakeoverAt,
        };
        use data_connector_api::accelerated::RegisteredAcceleratedTable;
        use std::sync::atomic::AtomicBool;

        /// Serves ids 1 to 3. While `unreadable`, its acceleration cannot be
        /// set up, with the error of a dataset log that is reading its state
        /// back. Counts each setup.
        #[derive(Debug, Default)]
        struct Reopening {
            /// The connector [`serving`] registered it under.
            connector: String,
            unreadable: AtomicBool,
            setups: AtomicUsize,
            /// Each setup waits for this.
            setup: tokio::sync::Mutex<()>,
            /// Reads of the source's table, each of which waits for `source`.
            reads: AtomicUsize,
            source: tokio::sync::Mutex<()>,
            /// Requests for the table to write to, each of which waits for `writer`.
            writers: AtomicUsize,
            writer: tokio::sync::Mutex<()>,
            /// While set, no connector can be built.
            unreachable: AtomicBool,
            /// Told of each table that is built and not registered yet.
            takeover: Option<Arc<Takeover>>,
        }

        impl Reopening {
            fn source_at(&self, path: &str) -> String {
                format!("{}:{path}", self.connector)
            }
        }

        fn three_ids() -> Arc<dyn TableProvider> {
            let schema = empty_table().schema();
            let ids = arrow::array::Int64Array::from(vec![1, 2, 3]);
            let rows = arrow::array::RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])
                .expect("three ids");
            Arc::new(
                datafusion::datasource::MemTable::try_new(schema, vec![vec![rows]])
                    .expect("a table of three ids"),
            )
        }

        struct ReopeningConnectorFactory {
            reopening: Arc<Reopening>,
        }

        #[derive(Debug)]
        struct ReopeningConnector {
            reopening: Arc<Reopening>,
        }

        impl DataConnectorFactory for ReopeningConnectorFactory {
            fn as_any(&self) -> &dyn Any {
                self
            }

            fn create<'a>(
                &'a self,
                _params: ConnectorParams,
                _context: &'a dyn crate::dataconnector::ConnectorContext,
            ) -> Pin<Box<dyn Future<Output = NewDataConnectorResult> + Send + 'a>> {
                let reopening = Arc::clone(&self.reopening);
                Box::pin(async move {
                    if reopening.unreachable.load(Ordering::SeqCst) {
                        return Err("the source cannot be reached".into());
                    }
                    Ok(Arc::new(ReopeningConnector { reopening }) as Arc<dyn DataConnector>)
                })
            }

            fn prefix(&self) -> &'static str {
                "reopening"
            }

            fn parameters(&self) -> &'static [ParameterSpec] {
                &[]
            }
        }

        #[async_trait]
        impl DataConnector for ReopeningConnector {
            fn as_any(&self) -> &dyn Any {
                self
            }

            async fn read_provider(
                &self,
                _context: &dyn crate::dataconnector::ConnectorContext,
                _dataset: &DatasetSpec,
            ) -> DataConnectorResult<Arc<dyn TableProvider>> {
                self.reopening.reads.fetch_add(1, Ordering::SeqCst);
                drop(self.reopening.source.lock().await);
                Ok(three_ids())
            }

            async fn read_write_provider(
                &self,
                _context: &dyn crate::dataconnector::ConnectorContext,
                _dataset: &DatasetSpec,
            ) -> Option<DataConnectorResult<Arc<dyn TableProvider>>> {
                self.reopening.writers.fetch_add(1, Ordering::SeqCst);
                drop(self.reopening.writer.lock().await);
                Some(Ok(three_ids()))
            }

            async fn on_accelerator_setup(
                &self,
                _dataset: &DatasetSpec,
                _accelerator: &mut dyn data_connector_api::accelerated::AcceleratorSetup,
            ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
                self.reopening.setups.fetch_add(1, Ordering::SeqCst);
                drop(self.reopening.setup.lock().await);
                if self.reopening.unreadable.load(Ordering::SeqCst) {
                    return Err(Box::new(cayenne::CatalogError::StateRecoveryPending {
                        source: util::retry_strategy::StateRecoveryError::Pending {
                            message: "the log is reading its state back".to_string(),
                        },
                    }));
                }
                Ok(())
            }

            async fn on_accelerated_table_registration(
                &self,
                _dataset: &DatasetSpec,
                _accelerated_table: &mut dyn RegisteredAcceleratedTable,
            ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
                if let Some(takeover) = &self.reopening.takeover {
                    takeover.registering().await;
                }
                Ok(())
            }
        }

        fn orders() -> TableReference {
            TableReference::bare("orders")
        }

        /// A runtime that has loaded the accelerated dataset `orders`.
        async fn serving_orders() -> (Arc<crate::Runtime>, Arc<Reopening>) {
            serving_orders_and(&[]).await
        }

        /// A runtime that has loaded `orders` and `others`, all accelerated.
        async fn serving_orders_and(others: &[&str]) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            let mut datasets = vec![("reopening:any", "orders")];
            datasets.extend(others.iter().map(|name| ("reopening:any", *name)));
            serving_accelerated(&datasets, &spicepod::component::access::AccessMode::Read).await
        }

        /// A runtime that has loaded these accelerated datasets, `orders` among them.
        /// `reopening` in a source stands for the connector of this runtime.
        async fn serving_accelerated(
            datasets: &[(&str, &str)],
            access: &spicepod::component::access::AccessMode,
        ) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            serve(|reopening| {
                datasets
                    .iter()
                    .map(|(from, name)| {
                        let from = match from.strip_prefix("reopening:") {
                            Some(path) => reopening.source_at(path),
                            None => (*from).to_string(),
                        };
                        let mut dataset = accelerated_dataset(&from, name);
                        dataset.access = access.clone();
                        dataset
                    })
                    .collect()
            })
            .await
        }

        /// [`serving_orders`], with `others` declared before it.
        async fn serving(
            mut others: Vec<spicepod::component::dataset::Dataset>,
        ) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            serve(|reopening| {
                others.push(accelerated_dataset(&reopening.source_at("any"), "orders"));
                others
            })
            .await
        }

        fn accelerated_dataset(from: &str, name: &str) -> spicepod::component::dataset::Dataset {
            let mut dataset = spicepod_dataset(from, name);
            dataset.acceleration = Some(spicepod::acceleration::Acceleration {
                enabled: true,
                ..spicepod::acceleration::Acceleration::default()
            });
            dataset
        }

        async fn serve(
            datasets: impl FnOnce(&Reopening) -> Vec<spicepod::component::dataset::Dataset>,
        ) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            serve_as(crate::config::Role::Server, datasets).await
        }

        async fn serve_as(
            role: crate::config::Role,
            datasets: impl FnOnce(&Reopening) -> Vec<spicepod::component::dataset::Dataset>,
        ) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            serve_app(role, |reopening| {
                datasets(reopening)
                    .into_iter()
                    .fold(
                        app::AppBuilder::new("writer_change_reload"),
                        app::AppBuilder::with_dataset,
                    )
                    .build()
            })
            .await
        }

        /// A runtime that has loaded this app, `orders` among its datasets.
        async fn serve_app(
            role: crate::config::Role,
            app: impl FnOnce(&Reopening) -> App,
        ) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            // The registry is shared by every test of the process.
            static SERVED: AtomicUsize = AtomicUsize::new(0);
            let reopening = Arc::new(Reopening {
                connector: format!("reopening_{}", SERVED.fetch_add(1, Ordering::Relaxed)),
                ..Reopening::default()
            });
            register_connector_factory(
                &reopening.connector,
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::clone(&reopening),
                }),
            )
            .await;
            let mut config = crate::config::Config::new();
            config.cluster.role = Some(role);
            let runtime = Arc::new(
                crate::Runtime::builder()
                    .with_app(app(&reopening))
                    .with_runtime_config(config)
                    .with_datasets_health_monitor()
                    .build()
                    .await,
            );
            Arc::clone(&runtime).set_components_initializing().await;
            Arc::clone(&runtime).load_datasets().await;
            expect_orders(&runtime).await;
            (runtime, reopening)
        }

        /// `orders`, read from `from` and accelerated in a state location that
        /// instances can share, in `directory`.
        fn app_with_shared_orders(from: &str, directory: &std::path::Path) -> App {
            let mut dataset = spicepod_dataset(from, "orders");
            dataset.acceleration = Some(spicepod::acceleration::Acceleration {
                enabled: true,
                engine: Some("cayenne".into()),
                mode: Some(spicepod::acceleration::Mode::File),
                ..spicepod::acceleration::Acceleration::default()
            });
            let mut app = app::AppBuilder::new("writer_change_reload")
                .with_dataset(dataset)
                .build();
            app.runtime
                .params
                .insert("cayenne_vnext".into(), "enabled".into());
            app.runtime.state = Some(spicepod::component::runtime::RuntimeState {
                location: url::Url::from_directory_path(directory)
                    .expect("state URL")
                    .to_string(),
                params: None,
            });
            app
        }

        /// The accelerator's table that queries on `name` read.
        async fn table_under(runtime: &crate::Runtime, name: &str) -> Arc<dyn TableProvider> {
            let registered = runtime
                .df
                .get_accelerated_table_provider(name)
                .await
                .expect("an accelerated table");
            spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
                registered.as_ref(),
                spice_table::LayerWalk::Read,
            )
            .expect("an accelerated table")
            .get_accelerator()
        }

        async fn ids(runtime: &crate::Runtime) -> std::result::Result<Vec<i64>, String> {
            ids_of(runtime, "orders").await
        }

        async fn ids_of(
            runtime: &crate::Runtime,
            table: &str,
        ) -> std::result::Result<Vec<i64>, String> {
            let batches = runtime
                .df
                .ctx
                .sql(&format!("SELECT id FROM {table} ORDER BY id"))
                .await
                .map_err(|error| error.to_string())?
                .collect()
                .await
                .map_err(|error| error.to_string())?;
            Ok(batches
                .iter()
                .flat_map(|batch| {
                    arrow::array::AsArray::as_primitive::<arrow::datatypes::Int64Type>(
                        batch.column(0),
                    )
                    .values()
                    .to_vec()
                })
                .collect())
        }

        /// Waits for `orders` to serve its three rows.
        async fn expect_orders(runtime: &crate::Runtime) {
            expect_rows_in(runtime, "orders").await;
        }

        async fn expect_rows_in(runtime: &crate::Runtime, table: &str) {
            let served =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    ids_of(runtime, table).await == Ok(vec![1, 2, 3])
                })
                .await;
            assert!(
                served,
                "{table} must load: {:?}",
                ids_of(runtime, table).await
            );
        }

        fn status_of_orders(runtime: &crate::Runtime) -> Option<status::ComponentStatus> {
            runtime
                .status()
                .get_dataset_statuses()
                .get(&orders())
                .cloned()
        }

        /// Moves the clock past the next retry without waiting for it.
        async fn pass_a_retry() {
            // The loop computes its deadline when it runs.
            tokio::task::yield_now().await;
            tokio::time::pause();
            tokio::time::advance(crate::datafusion::WRITER_ROLE_RELOAD_RETRY).await;
            tokio::time::resume();
        }

        /// The state of a shared acceleration can be unreadable for a while,
        /// as it is while a log reads it back after a storage outage. The table
        /// registered before then serves the same committed rows, so a reopen
        /// that fails for that reason leaves it registered, and is tried again
        /// until it succeeds.
        #[tokio::test]
        async fn a_dataset_whose_state_cannot_be_read_yet_serves_until_it_reopens() {
            let (runtime, reopening) = serving_orders().await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let served = runtime.df.capture_table_instance(&orders()).await;

            reopening.unreadable.store(true, Ordering::SeqCst);
            let setups = reopening.setups.load(Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let failed =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reopening.setups.load(Ordering::SeqCst) > setups
                        && matches!(
                            status_of_orders(&runtime),
                            Some(status::ComponentStatus::Error(_))
                        )
                })
                .await;
            assert!(
                failed,
                "premise: the replacement must fail to build: {:?}",
                status_of_orders(&runtime)
            );
            let warned = |text: &'static str| {
                status_of_orders(&runtime).is_some_and(|status| {
                    status
                        .error_message()
                        .is_some_and(|message| message.contains(text))
                })
            };
            assert!(
                warned("so its queries may return stale rows"),
                "{:?}",
                status_of_orders(&runtime)
            );

            assert_eq!(
                ids(&runtime).await,
                Ok(vec![1, 2, 3]),
                "the registered table must keep serving while its replacement cannot be built"
            );
            assert!(
                runtime.df.table_instance_is_current(&served).await,
                "the table registered before the reload must stay registered"
            );

            // Still unreadable at the next try, which leaves the table too.
            let setups = reopening.setups.load(Ordering::SeqCst);
            let tried_again =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if reopening.setups.load(Ordering::SeqCst) > setups {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(tried_again, "the reload must be tried again by itself");
            assert_eq!(ids(&runtime).await, Ok(vec![1, 2, 3]));

            let table = table_under(&runtime, "orders").await;
            spice_table::find_concrete::<cayenne::CayenneTableProvider>(
                table.as_ref(),
                spice_table::LayerWalk::Write,
            )
            .expect("orders is accelerated by Cayenne")
            .mark_publication_outcome_unknown();
            let refusal_warned =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if warned("so its queries fail until it reopens") {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(refusal_warned, "{:?}", status_of_orders(&runtime));

            reopening.unreadable.store(false, Ordering::SeqCst);
            let reopened =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if !runtime.df.table_instance_is_current(&served).await {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(
                reopened,
                "the dataset must reopen once its state is readable"
            );
            expect_orders(&runtime).await;
            let ready = test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                status_of_orders(&runtime) == Some(status::ComponentStatus::Ready)
            })
            .await;
            assert!(ready, "{:?}", status_of_orders(&runtime));

            // The table that replaced it is not reloaded again.
            let reopened = runtime.df.capture_table_instance(&orders()).await;
            let setups = reopening.setups.load(Ordering::SeqCst);
            for _ in 0..3 {
                pass_a_retry().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(reopening.setups.load(Ordering::SeqCst), setups);
            assert!(runtime.df.table_instance_is_current(&reopened).await);

            runtime.status.mark_shutdown();
        }

        fn app_with_orders(from: &str, time_column: Option<&str>) -> Arc<App> {
            let mut dataset = spicepod_dataset(from, "orders");
            dataset.time_column = time_column.map(ToString::to_string);
            dataset.acceleration = Some(spicepod::acceleration::Acceleration {
                enabled: true,
                ..spicepod::acceleration::Acceleration::default()
            });
            Arc::new(
                app::AppBuilder::new("writer_change_reload")
                    .with_dataset(dataset)
                    .build(),
            )
        }

        /// What a reopening waits for when an edit is applied.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum EditedAt {
            /// The read of the source.
            Source,
            /// The source's table to write to.
            Writer,
            /// Building the table, which every change of the dataset waits for.
            Setup,
        }

        #[derive(Clone, Copy, Debug)]
        struct Edited {
            at: EditedAt,
            /// Whether the reopening has a table to replace. Without one it is a full
            /// reload.
            registered: bool,
            /// Whether the reopening fails.
            unreadable: bool,
        }

        fn every_edit() -> Vec<Edited> {
            let mut edits = Vec::new();
            for at in [EditedAt::Source, EditedAt::Writer, EditedAt::Setup] {
                for registered in [true, false] {
                    for unreadable in [false, true] {
                        edits.push(Edited {
                            at,
                            registered,
                            unreadable,
                        });
                    }
                }
            }
            edits
        }

        async fn unregister_orders(runtime: &Arc<crate::Runtime>) {
            let settled =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.dataset_loads.is_active(&orders())
                })
                .await;
            assert!(settled, "premise: the first load must end");
            let app = runtime.read_app().await.expect("an app is installed");
            let dataset = runtime
                .declared_dataset(&app, &orders())
                .expect("orders is declared");
            assert!(
                Arc::clone(runtime)
                    .remove_dataset(
                        orders(),
                        dataset.acceleration.as_ref(),
                        CacheInvalidation::Reload,
                    )
                    .await
            );
        }

        async fn serving_for(edited: Edited) -> (Arc<crate::Runtime>, Arc<Reopening>) {
            let access = match edited.at {
                EditedAt::Writer => spicepod::component::access::AccessMode::ReadWrite,
                EditedAt::Source | EditedAt::Setup => spicepod::component::access::AccessMode::Read,
            };
            serving_accelerated(&[("reopening:any", "orders")], &access).await
        }

        /// Applies `app` while `orders` reopens, then lets the reopening go on. A wait
        /// for the source before the table is built must not hold the edit up.
        async fn apply_while_orders_reopens(
            runtime: &Arc<crate::Runtime>,
            reopening: &Reopening,
            changes: &tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
            app: Arc<App>,
            edited: Edited,
        ) {
            if !edited.registered {
                unregister_orders(runtime).await;
            }
            let (gate, reached) = match edited.at {
                EditedAt::Source => (&reopening.source, &reopening.reads),
                EditedAt::Writer => (&reopening.writer, &reopening.writers),
                EditedAt::Setup => (&reopening.setup, &reopening.setups),
            };
            let held = gate.lock().await;
            let before = reached.load(Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let started =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reached.load(Ordering::SeqCst) > before
                })
                .await;
            assert!(
                started,
                "premise: the dataset must be reopening ({edited:?})"
            );
            assert_eq!(runtime.df.table_exists(&orders()), edited.registered);

            reopening
                .unreadable
                .store(edited.unreadable, Ordering::SeqCst);
            let mut edit = tokio::spawn(Arc::clone(runtime).apply_app(app));
            if edited.at == EditedAt::Setup {
                let under_way =
                    test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                        edit.is_finished() || runtime.dataset_loads.is_changing(&orders())
                    })
                    .await;
                assert!(
                    under_way,
                    "premise: the edit must be under way ({edited:?})"
                );
                drop(held);
                assert!(edit.await.expect("the edit is applied"));
            } else {
                let applied = tokio::time::timeout(Duration::from_secs(30), &mut edit)
                    .await
                    .unwrap_or_else(|_| {
                        panic!("the edit must not wait for the source ({edited:?})")
                    });
                assert!(applied.expect("the edit is applied"));
                drop(held);
            }
        }

        /// Applies `app` while `orders` reopens, and returns once the reopening and
        /// the edit have ended.
        async fn edit_while_orders_reopens(app: Arc<App>, edited: Edited) -> Arc<crate::Runtime> {
            let (runtime, reopening) = serving_for(edited).await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            let reopenings = tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            apply_while_orders_reopens(&runtime, &reopening, &changes, app, edited).await;
            // Tries again what it put off for the edit.
            for _ in 0..3 {
                pass_a_retry().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // The loop ends once it has handled the request, a first load included.
            drop(changes);
            tokio::time::timeout(Duration::from_secs(60), reopenings)
                .await
                .expect("the reopening must end")
                .expect("the reload loop does not panic");
            reopening.unreadable.store(false, Ordering::SeqCst);
            let settled =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.dataset_loads.is_active(&orders())
                })
                .await;
            assert!(settled, "every load must end ({edited:?})");
            runtime
        }

        /// Regression test for #18466.
        #[tokio::test]
        async fn a_dataset_removed_while_it_reopens_stays_removed() {
            for edited in every_edit() {
                let runtime = edit_while_orders_reopens(
                    Arc::new(app::AppBuilder::new("writer_change_reload").build()),
                    edited,
                )
                .await;
                assert!(
                    !runtime.df.table_exists(&orders()),
                    "the removed definition must not be registered again ({edited:?})"
                );
                assert!(!runtime.dataset_loads.is_active(&orders()));
                runtime.status.mark_shutdown();
            }
        }

        /// Regression test for #18466.
        #[tokio::test]
        async fn a_dataset_edited_while_it_reopens_keeps_its_new_definition() {
            register_connector_factory(
                "edited",
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::new(Reopening::default()),
                }),
            )
            .await;
            for edited in every_edit() {
                let mut dataset = spicepod_dataset("edited:any", "orders");
                dataset.acceleration = None;
                let runtime = edit_while_orders_reopens(
                    Arc::new(
                        app::AppBuilder::new("writer_change_reload")
                            .with_dataset(dataset)
                            .build(),
                    ),
                    edited,
                )
                .await;
                expect_orders(&runtime).await;
                let table = runtime
                    .df
                    .get_accelerated_table_provider("orders")
                    .await
                    .expect("orders is registered");
                assert!(
                    spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
                        table.as_ref(),
                        spice_table::LayerWalk::Read,
                    )
                    .is_none(),
                    "the replaced definition must not be registered again ({edited:?})"
                );
                assert_eq!(
                    status_of_orders(&runtime),
                    Some(status::ComponentStatus::Ready),
                    "{edited:?}"
                );
                runtime.status.mark_shutdown();
            }
        }

        /// Datasets reopen one after another, so one whose table something else is
        /// about to replace must not keep the next one waiting.
        #[tokio::test]
        async fn a_dataset_that_cannot_reopen_yet_does_not_hold_up_another() {
            let (runtime, _reopening) = serving_orders_and(&["customers"]).await;
            let customers = TableReference::bare("customers");
            expect_rows_in(&runtime, "customers").await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let served = runtime.df.capture_table_instance(&orders()).await;
            let other = runtime.df.capture_table_instance(&customers).await;

            let permit = runtime
                .df
                .permit_to_replace(&orders(), &served)
                .await
                .expect("the runtime is not shutting down")
                .expect("nothing else is replacing orders");
            for name in [orders(), customers] {
                changes
                    .send(WriterRoleChange::Dataset(name))
                    .expect("the reload loop runs");
            }
            let reopened =
                test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                    !runtime.df.table_instance_is_current(&other).await
                })
                .await;
            assert!(reopened, "customers must reopen while orders cannot");
            expect_rows_in(&runtime, "customers").await;
            assert!(runtime.df.table_instance_is_current(&served).await);
            assert_eq!(ids(&runtime).await, Ok(vec![1, 2, 3]));

            drop(permit);
            let reopened =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if !runtime.df.table_instance_is_current(&served).await {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(reopened, "orders must reopen by itself once it can");
            expect_orders(&runtime).await;
            runtime.status.mark_shutdown();
        }

        /// A `localpod` dataset reads the table its parent has registered, so it
        /// must not load again while its parent, asked first, still does.
        #[tokio::test]
        async fn a_localpod_dataset_loads_again_after_its_parent() {
            let (runtime, reopening) = serving_accelerated(
                &[("reopening:any", "orders"), ("localpod:orders", "copy")],
                &spicepod::component::access::AccessMode::Read,
            )
            .await;
            let copy = TableReference::bare("copy");
            expect_rows_in(&runtime, "copy").await;
            let settled =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.dataset_loads.is_active(&orders())
                        && !runtime.dataset_loads.is_active(&copy)
                })
                .await;
            assert!(settled, "premise: both loads must end");
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            // With no table to replace, both have to load again.
            let app = runtime.read_app().await.expect("an app is installed");
            for name in [&copy, &orders()] {
                let dataset = runtime
                    .declared_dataset(&app, name)
                    .expect("the dataset is declared");
                assert!(
                    Arc::clone(&runtime)
                        .remove_dataset(
                            name.clone(),
                            dataset.acceleration.as_ref(),
                            CacheInvalidation::Reload,
                        )
                        .await
                );
            }

            // An unrelated load that does not end must not hold these back.
            let permits = &runtime.dataset_load_semaphore;
            permits.forget_permits(permits.available_permits());
            let source = reopening.source.lock().await;
            let reads = reopening.reads.load(Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let loading =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reopening.reads.load(Ordering::SeqCst) > reads
                })
                .await;
            assert!(loading, "premise: orders must be loading again");
            changes
                .send(WriterRoleChange::Dataset(copy.clone()))
                .expect("the reload loop runs");
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(200)).await;
                pass_a_retry().await;
            }
            assert!(!runtime.df.table_exists(&orders()));
            assert!(!runtime.df.table_exists(&copy));
            drop(source);

            expect_orders(&runtime).await;
            expect_rows_in(&runtime, "copy").await;
            runtime.status.mark_shutdown();
        }

        /// What refuses an edit, each before the edit touches the dataset.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Refusal {
            Preflight,
            Engine,
            /// The definition cannot be built.
            Invalid,
        }

        fn refused_edit(refusal: Refusal, reopening: &Reopening) -> Arc<App> {
            let mut dataset = spicepod_dataset(&reopening.source_at("any"), "orders");
            let mut acceleration = spicepod::acceleration::Acceleration {
                enabled: true,
                engine: Some("cayenne".into()),
                ..spicepod::acceleration::Acceleration::default()
            };
            match refusal {
                Refusal::Preflight => {
                    acceleration = durable_write_back_acceleration();
                    acceleration.mode = Some(spicepod::acceleration::Mode::Memory);
                }
                Refusal::Engine => {
                    acceleration.mode = Some(spicepod::acceleration::Mode::File);
                    acceleration.params =
                        Some(spicepod::param::Params::from_string_map(HashMap::from([
                            (
                                "cayenne_file_path".to_string(),
                                "s3://bucket--usw2-az1--x-s3/".to_string(),
                            ),
                            ("cayenne_s3_zone_ids".to_string(), "usw2-az1".to_string()),
                        ])));
                }
                Refusal::Invalid => {
                    dataset.check_availability_interval = Some("not a duration".to_string());
                }
            }
            dataset.acceleration = Some(acceleration);
            Arc::new(
                app::AppBuilder::new("writer_change_reload")
                    .with_dataset(dataset)
                    .build(),
            )
        }

        /// A change that takes the dataset right after a full reload claimed it leaves
        /// that reload nothing to load with.
        #[tokio::test]
        async fn a_full_reload_whose_claim_was_revoked_loads_nothing() {
            let (runtime, _reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let app = runtime.read_app().await.expect("an app is installed");
            let dataset = runtime
                .declared_dataset(&app, &orders())
                .expect("orders is declared");
            let connector = runtime
                .load_dataset_connector(Arc::clone(&dataset))
                .await
                .expect("a connector");
            let claim = runtime
                .df
                .claim_for_reload(&orders(), || async { true })
                .await
                .expect("the runtime is not shutting down")
                .expect("nothing else holds orders");
            runtime
                .df
                .remove_table(&orders())
                .await
                .expect("the change removes the dataset");
            assert!(claim.is_revoked());

            let retry = runtime
                .full_reload(
                    &dataset,
                    connector,
                    claim,
                    ReloadCause::WriterChanged,
                    false,
                )
                .await;
            assert!(retry.is_none());
            assert!(!runtime.df.table_exists(&orders()));
            runtime.status.mark_shutdown();
        }

        /// An edit that takes the dataset from its full reload can fail to load it
        /// itself. Nothing is registered then, so it must be tried again.
        #[tokio::test]
        async fn a_dataset_whose_edit_cannot_load_yet_is_loaded_once_it_can() {
            let edit = Arc::new(Reopening::default());
            register_connector_factory(
                "unreachable",
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::clone(&edit),
                }),
            )
            .await;
            for accelerated in [true, false] {
                edit.unreachable.store(true, Ordering::SeqCst);
                let edited = Edited {
                    at: EditedAt::Source,
                    registered: false,
                    unreadable: false,
                };
                let (runtime, reopening) = serving_for(edited).await;
                let accelerator = count_initializations(&runtime).await;
                let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
                tokio::spawn(crate::Runtime::reload_on_writer_changes(
                    Arc::downgrade(&runtime),
                    requests,
                ));
                let mut app = App::clone(&app_with_orders("unreachable:any", None));
                if !accelerated {
                    app.datasets[0].acceleration = None;
                }
                let app = Arc::new(app);
                let reads = edit.reads.load(Ordering::SeqCst);
                apply_while_orders_reopens(&runtime, &reopening, &changes, app, edited).await;
                let initialized = accelerator.init_calls();
                for _ in 0..3 {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    pass_a_retry().await;
                }
                assert!(
                    !runtime.df.table_exists(&orders()),
                    "accelerated: {accelerated}"
                );
                assert_eq!(edit.reads.load(Ordering::SeqCst), reads);

                edit.unreachable.store(false, Ordering::SeqCst);
                let loaded =
                    test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                        if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                            return true;
                        }
                        pass_a_retry().await;
                        false
                    })
                    .await;
                assert!(loaded, "{:?}", status_of_orders(&runtime));
                assert!(edit.reads.load(Ordering::SeqCst) > reads);
                // The edit may have replaced what was stored.
                assert_eq!(accelerator.init_calls() > initialized, accelerated);
                runtime.status.mark_shutdown();
            }
        }

        /// The last definition that was not refused is the one a table was loaded with.
        #[tokio::test]
        async fn a_change_of_writer_after_refused_edits_reopens_the_last_accepted_one() {
            let accepted = Arc::new(Reopening::default());
            register_connector_factory(
                "accepted",
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::clone(&accepted),
                }),
            )
            .await;
            let (runtime, reopening) = serving_orders().await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            for app in [
                app_with_orders("accepted:any", None),
                refused_edit(Refusal::Preflight, &reopening),
                refused_edit(Refusal::Invalid, &reopening),
                refused_edit(Refusal::Engine, &reopening),
            ] {
                assert!(Arc::clone(&runtime).apply_app(app).await);
            }
            expect_orders(&runtime).await;
            let served = runtime.df.capture_table_instance(&orders()).await;
            let replaced = reopening.setups.load(Ordering::SeqCst);
            let setups = accepted.setups.load(Ordering::SeqCst);
            assert!(setups > 0, "premise: the first edit must be loaded");

            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let reopened =
                test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                    !runtime.df.table_instance_is_current(&served).await
                })
                .await;
            assert!(reopened, "{:?}", status_of_orders(&runtime));
            expect_orders(&runtime).await;
            assert!(accepted.setups.load(Ordering::SeqCst) > setups);
            assert_eq!(reopening.setups.load(Ordering::SeqCst), replaced);

            assert!(
                Arc::clone(&runtime)
                    .apply_app(app_with_orders(&reopening.source_at("any"), None))
                    .await
            );
            assert!(runtime.dataset_loads.standing(&orders()).is_none());
            runtime.status.mark_shutdown();
        }

        /// `orders` in a shared state location, with its reloads for a change of writer.
        struct Reloads {
            runtime: Arc<crate::Runtime>,
            reopening: Arc<Reopening>,
            writes: tokio::sync::watch::Sender<bool>,
            reopens: tokio::sync::watch::Sender<u64>,
            _writer: tokio::sync::watch::Sender<Option<Arc<str>>>,
            _location: tempfile::TempDir,
            /// Before the last reload asked for here began.
            asked: tokio::time::Instant,
        }

        impl Reloads {
            /// This instance `writes` `orders` or does not, from its next reload on.
            async fn new(writes: bool) -> Self {
                let location = tempfile::tempdir().expect("state location");
                let (runtime, reopening) = serve_app(crate::config::Role::Server, |reopening| {
                    app_with_shared_orders(&reopening.source_at("any"), location.path())
                })
                .await;
                let accelerator = count_initializations(&runtime).await;
                let (writes, writes_rx) = tokio::sync::watch::channel(writes);
                let (lease_tx, lease) = tokio::sync::watch::channel(None);
                let (reopens, reopens_rx) = tokio::sync::watch::channel(0);
                *accelerator.role.lock() = Some(data_accelerator_api::WriterRole {
                    read_replica_of: None,
                    writes: writes_rx,
                    writer: lease,
                    reopens: reopens_rx,
                });
                tokio::spawn(crate::Runtime::reload_on_writer_changes(
                    Arc::downgrade(&runtime),
                    runtime
                        .df
                        .take_writer_role_changes()
                        .expect("nothing else handles the changes of writer"),
                ));
                Self {
                    runtime,
                    reopening,
                    writes,
                    reopens,
                    _writer: lease_tx,
                    _location: location,
                    asked: tokio::time::Instant::now(),
                }
            }

            /// As [`Self::new`], once a reload has failed: the state stays unreadable.
            async fn failed(writes: bool) -> Self {
                let mut this = Self::new(writes).await;
                this.reopening.unreadable.store(true, Ordering::SeqCst);
                this.begin().await;
                this.settled().await;
                this
            }

            /// Asks for a reload, as the table does, and returns once it runs.
            async fn begin(&mut self) {
                let tries = self.tries();
                self.asked = tokio::time::Instant::now();
                self.ask();
                assert!(self.tried_since(tries).await, "premise: the reload runs");
            }

            fn ask(&self) {
                self.runtime
                    .df
                    .writer_role_changes()
                    .send(WriterRoleChange::Dataset(orders()))
                    .expect("the reload loop runs");
            }

            /// The reloads that follow one during which this instance starts and stops
            /// writing `orders`, after its new table was opened as a replica's.
            async fn after_one_with(turns: &[bool]) -> usize {
                let mut this = Self::new(false).await;
                let reopening = Arc::clone(&this.reopening);
                let setup = reopening.setup.lock().await;
                this.begin().await;
                let tries = this.tries();
                // As the table that is being replaced may still do.
                this.ask();
                for writes in turns {
                    this.writes.send_replace(*writes);
                }
                drop(setup);
                if *this.writes.borrow() {
                    this.tried_since(tries).await;
                }
                let reloads = this.settled().await - tries;
                this.runtime.status.mark_shutdown();
                reloads
            }

            fn tries(&self) -> usize {
                self.reopening.setups.load(Ordering::SeqCst)
            }

            /// Whether another try comes in less than the wait for one.
            async fn tried_since(&self, tries: usize) -> bool {
                test_framework::utils::wait_until_true(WRITER_ROLE_RELOAD_RETRY / 2, || async {
                    self.tries() > tries
                })
                .await
            }

            /// The tries so far, once half a second passes without another.
            async fn settled(&self) -> usize {
                let mut tries = self.tries();
                for _ in 0..10 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if self.tries() == tries {
                        return tries;
                    }
                    tries = self.tries();
                }
                panic!("the reload is tried again and again: {tries} tries");
            }
        }

        /// A reload that failed while the state could not be read is tried again
        /// as soon as this instance writes the dataset again, or is asked to
        /// reopen it, rather than once the wait of [`WRITER_ROLE_RELOAD_RETRY`]
        /// is over. Each signal is worth one try.
        #[tokio::test]
        async fn a_failed_reopen_is_tried_again_once_the_state_can_be_read() {
            for writes_again in [true, false] {
                let reload = Reloads::failed(!writes_again).await;
                let tries = reload.tries();
                if writes_again {
                    reload.writes.send_replace(true);
                } else {
                    reload.reopens.send_replace(1);
                }
                assert!(
                    reload.tried_since(tries).await,
                    "writes_again={writes_again}: the reload must be tried again at once"
                );
                assert_eq!(
                    reload.settled().await,
                    tries + 1,
                    "writes_again={writes_again}: one try"
                );
                reload.runtime.status.mark_shutdown();
            }
        }

        /// A recovery reads the source before it changes anything. If the table that asked
        /// for it is gone by then, it leaves whatever is registered now alone.
        #[tokio::test]
        async fn a_recovery_whose_table_was_replaced_changes_nothing() {
            for replaced in [false, true] {
                let location = tempfile::tempdir().expect("state location");
                let (runtime, reopening) = serve_app(crate::config::Role::Server, |reopening| {
                    app_with_shared_orders(&reopening.source_at("any"), location.path())
                })
                .await;
                expect_orders(&runtime).await;
                let app = runtime.read_app().await.expect("an app is installed");
                let dataset = runtime
                    .declared_dataset(&app, &orders())
                    .expect("orders is declared");
                let first = table_under(&runtime, "orders").await;
                let served = runtime.df.capture_table_instance(&orders()).await;

                let source = reopening.source.lock().await;
                let reads = reopening.reads.load(Ordering::SeqCst);
                let recovery = tokio::spawn({
                    let runtime = Arc::clone(&runtime);
                    async move {
                        runtime
                            .update_dataset_with_reload(
                                dataset,
                                BootstrapStatus::None.into(),
                                ReloadCause::SourceRecovered,
                                Some(&served),
                            )
                            .await
                    }
                });
                let reading =
                    test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                        reopening.reads.load(Ordering::SeqCst) > reads
                    })
                    .await;
                assert!(reading, "premise: the recovery reads the source");
                if replaced {
                    unregister_orders(&runtime).await;
                }
                let status = format!("{:?}", status_of_orders(&runtime));
                drop(source);
                let outcome = recovery.await.expect("the recovery ends");
                if replaced {
                    assert!(matches!(outcome, Some(LoadAgain::Abandoned)));
                    assert!(!runtime.df.table_exists(&orders()));
                    assert_eq!(format!("{:?}", status_of_orders(&runtime)), status);
                } else {
                    assert!(
                        outcome.is_none(),
                        "premise: the recovery replaces the table"
                    );
                    assert!(!Arc::ptr_eq(&first, &table_under(&runtime, "orders").await));
                }
                runtime.status.mark_shutdown();
            }
        }

        /// `"Orders"` and `orders` are two datasets, so a reload of one takes nothing over
        /// from the other.
        #[tokio::test]
        async fn a_dataset_is_not_taken_for_one_whose_name_differs_in_case() {
            let location = tempfile::tempdir().expect("state location");
            let (runtime, _reopening) = serve_app(crate::config::Role::Server, |reopening| {
                app_with_shared_orders(&reopening.source_at("any"), location.path())
            })
            .await;
            expect_orders(&runtime).await;
            let app = runtime.read_app().await.expect("an app is installed");
            let dataset = runtime
                .declared_dataset(&app, &orders())
                .expect("orders is declared");
            let mut other = (*dataset).clone();
            other.name = TableReference::bare("Orders");

            let refresher = runtime.registered_refresher(&dataset.name).await;
            assert!(refresher.is_some_and(|refresher| refresher.initial_load_completed()));
            assert!(runtime.registered_refresher(&other.name).await.is_none());
            assert!(
                runtime
                    .hand_over_registered_acceleration(&other)
                    .await
                    .is_none()
            );
            runtime.status.mark_shutdown();
        }

        /// While this instance writes the dataset all along, nothing says that its
        /// state can be read, so a failed reload waits [`WRITER_ROLE_RELOAD_RETRY`]
        /// for its next try.
        #[tokio::test]
        async fn a_failed_reopen_without_a_signal_waits_for_the_next_retry() {
            let reload = Reloads::failed(true).await;
            let tries = reload.tries();
            while reload.tries() == tries && reload.asked.elapsed() < WRITER_ROLE_RELOAD_RETRY * 2 {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(1)).await;
                tokio::time::resume();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let waited = reload.asked.elapsed();
            assert!(
                waited >= WRITER_ROLE_RELOAD_RETRY,
                "tried again after {waited:?}"
            );
            // Its time has come; a slow machine can still take a while to run it.
            assert!(
                reload.tried_since(tries).await,
                "the reload must be tried again by itself"
            );
            reload.runtime.status.mark_shutdown();
        }

        /// A dataset whose writer lease comes and goes is tried once each time this
        /// instance writes it again, and not when it stops writing it.
        #[tokio::test]
        async fn a_failed_reopen_is_tried_once_each_time_this_instance_writes_again() {
            let reload = Reloads::failed(true).await;
            for _ in 0..3 {
                let tries = reload.settled().await;
                reload.writes.send_replace(false);
                assert_eq!(reload.settled().await, tries, "it stopped writing");
                reload.writes.send_replace(true);
                assert!(reload.tried_since(tries).await, "it writes again");
                assert_eq!(reload.settled().await, tries + 1, "one try");
            }
            reload.runtime.status.mark_shutdown();
        }

        /// A table opened as a replica's takes no write, so a dataset that this instance
        /// writes again while it reopens is opened once more at once, and only once.
        #[tokio::test]
        async fn a_dataset_written_here_again_while_it_reopens_is_opened_once_more() {
            for turns in [&[true][..], &[true, false, true]] {
                assert_eq!(Reloads::after_one_with(turns).await, 1, "{turns:?}");
            }
        }

        /// What the replaced table asked for during the reload is answered by it, also if
        /// this instance wrote the dataset for a moment meanwhile.
        #[tokio::test]
        async fn a_reload_answers_what_was_asked_for_during_it() {
            for turns in [&[][..], &[true, false]] {
                assert_eq!(Reloads::after_one_with(turns).await, 0, "{turns:?}");
            }
        }

        /// Counts the initializations of accelerations from here on.
        async fn count_initializations(runtime: &crate::Runtime) -> Arc<FlakyInitAccelerator> {
            let registry = runtime.accelerator_engine_registry();
            let engine = registry
                .get_accelerator_engine(Engine::Cayenne)
                .await
                .expect("the Cayenne engine is registered");
            let accelerator = Arc::new(FlakyInitAccelerator::new(engine));
            registry
                .register_accelerator_engine(
                    Engine::Cayenne,
                    Arc::clone(&accelerator) as Arc<dyn data_accelerator_api::DataAccelerator>,
                )
                .await;
            accelerator
        }

        /// A runtime in which the full reload of `orders` failed once a Spicepod change
        /// to it had begun, and before that change took it.
        async fn unloaded_as_an_edit_begins() -> (
            Arc<crate::Runtime>,
            tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
            crate::init::dataset_loads::DatasetChange,
            Arc<FlakyInitAccelerator>,
        ) {
            let (runtime, reopening) = serving_orders_and(&["customers"]).await;
            let customers = TableReference::bare("customers");
            expect_rows_in(&runtime, "customers").await;
            unregister_orders(&runtime).await;
            let other = runtime.df.capture_table_instance(&customers).await;
            let accelerator = count_initializations(&runtime).await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let source = reopening.source.lock().await;
            let reads = reopening.reads.load(Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let loading =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reopening.reads.load(Ordering::SeqCst) > reads
                })
                .await;
            assert!(loading, "premise: orders must be loading again");

            let applying = runtime.dataset_loads.begin_change();
            runtime.dataset_loads.supersede(&orders()).await;
            reopening.unreadable.store(true, Ordering::SeqCst);
            let setups = reopening.setups.load(Ordering::SeqCst);
            drop(source);
            let failed =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reopening.setups.load(Ordering::SeqCst) > setups
                })
                .await;
            assert!(failed, "premise: the full reload must fail");
            reopening.unreadable.store(false, Ordering::SeqCst);
            // Reopens after orders was put off.
            changes
                .send(WriterRoleChange::Dataset(customers))
                .expect("the reload loop runs");
            let put_off =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.df.table_instance_is_current(&other).await
                })
                .await;
            assert!(put_off, "premise: orders must be put off");
            assert!(!runtime.df.table_exists(&orders()));
            (runtime, changes, applying, accelerator)
        }

        /// A full reload can fail once an edit has begun and before it takes the dataset.
        /// If the edit then cannot load it, nothing else is left to.
        #[tokio::test]
        async fn a_full_reload_that_fails_as_an_edit_begins_leaves_the_edit_to_load() {
            let edit = Arc::new(Reopening::default());
            register_connector_factory(
                "begun",
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::clone(&edit),
                }),
            )
            .await;
            edit.unreachable.store(true, Ordering::SeqCst);
            let (runtime, _changes, applying, _accelerator) = unloaded_as_an_edit_begins().await;
            *runtime.app.write().await = Some(Arc::new(
                app::AppBuilder::new("writer_change_reload")
                    .with_dataset(spicepod_dataset("begun:any", "orders"))
                    .build(),
            ));
            applying.installed();

            for _ in 0..3 {
                pass_a_retry().await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(!runtime.df.table_exists(&orders()));
            edit.unreachable.store(false, Ordering::SeqCst);
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            assert!(edit.reads.load(Ordering::SeqCst) > 0);
            runtime.status.mark_shutdown();
        }

        /// The definition stands if that edit is then refused. Its stored rows do too:
        /// initializing a `mode: file_create` acceleration deletes them.
        #[tokio::test]
        async fn a_full_reload_that_fails_as_a_refused_edit_begins_keeps_the_stored_rows() {
            let (runtime, _changes, applying, accelerator) = unloaded_as_an_edit_begins().await;
            drop(applying);
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            assert_eq!(accelerator.init_calls(), 0);
            runtime.status.mark_shutdown();
        }

        /// An engine can refuse an edit once the edit has taken the dataset.
        #[tokio::test]
        async fn a_dataset_whose_edit_the_engine_cannot_initialize_keeps_its_stored_rows() {
            let edited = Edited {
                at: EditedAt::Source,
                registered: false,
                unreadable: false,
            };
            let (runtime, reopening) = serving_for(edited).await;
            let accelerator = count_initializations(&runtime).await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            accelerator.fail_next_init();
            let app = app_with_orders(&reopening.source_at("other"), None);
            apply_while_orders_reopens(&runtime, &reopening, &changes, app, edited).await;
            assert_eq!(accelerator.init_calls(), 1);
            assert!(
                runtime.dataset_loads.standing(&orders()).is_some(),
                "premise: the edit must be refused"
            );
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            assert_eq!(accelerator.init_calls(), 1);
            runtime.status.mark_shutdown();
        }

        /// A `mode: file_create` is refused while another instance writes the acceleration.
        /// The dataset says so for as long as that lasts, and loads once this one writes it.
        #[tokio::test]
        async fn a_dataset_another_instance_writes_loads_once_this_instance_writes_it() {
            let (runtime, reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let accelerator = count_initializations(&runtime).await;
            let writes = accelerator.written_by_another_instance();
            let edit = app_with_orders(&reopening.source_at("other"), None);
            assert!(Arc::clone(&runtime).apply_app(edit).await);

            // Enough attempts that the next one is more than a minute away.
            for _ in 0..12 {
                pass_an_attempt(&accelerator).await;
            }
            assert!(!runtime.df.table_exists(&orders()));
            assert!(
                orders_await_their_writer(&runtime),
                "{:?}",
                status_of_orders(&runtime)
            );

            writes.send_replace(true);
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                    ids(&runtime).await == Ok(vec![1, 2, 3])
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            runtime.status.mark_shutdown();
        }

        /// Moves the clock past the next attempt to initialize an acceleration another
        /// instance writes, and waits for that attempt.
        async fn pass_an_attempt(accelerator: &FlakyInitAccelerator) {
            let attempts = accelerator.init_calls();
            let started = std::time::Instant::now();
            while accelerator.init_calls() == attempts {
                assert!(
                    started.elapsed() < Duration::from_secs(60),
                    "{attempts} attempts"
                );
                tokio::time::pause();
                tokio::time::advance(Duration::from_mins(10)).await;
                tokio::time::resume();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }

        fn orders_await_their_writer(runtime: &crate::Runtime) -> bool {
            matches!(status_of_orders(runtime), Some(status::ComponentStatus::Error(Some(message)))
                if message.contains("is written by another Spice instance, so `mode: file_create`"))
        }

        /// The other instance can write the acceleration for as long as both run, so startup
        /// ends without the dataset, and without a `localpod` chain that has a waiting
        /// dataset, but not before the dataset that chain reads. What reads a waiting
        /// dataset loads after it.
        #[tokio::test]
        async fn startup_does_not_wait_for_a_dataset_another_instance_writes() {
            register_connector_factory("schema_only", Arc::new(SchemaOnlyConnectorFactory)).await;
            let mut accelerated = spicepod_dataset("schema_only:any", "orders");
            accelerated.acceleration = Some(spicepod::acceleration::Acceleration {
                enabled: true,
                ..spicepod::acceleration::Acceleration::default()
            });
            let view = |name: &str, table: &str| {
                let mut view = spicepod::component::view::View::new(name.to_string());
                view.sql = Some(format!("SELECT id FROM {table}"));
                view
            };
            let mut accelerated_pod = spicepod_dataset("localpod:customers_pod", "customers_copy");
            accelerated_pod.acceleration = accelerated.acceleration.clone();
            let app = app::AppBuilder::new("writer_change_reload")
                .with_dataset(accelerated)
                .with_dataset(spicepod_dataset("schema_only:any", "customers"))
                .with_dataset(spicepod_dataset("localpod:customers", "customers_pod"))
                .with_dataset(accelerated_pod)
                .with_dataset(spicepod_dataset("localpod:orders", "orders_pod"))
                .with_view(view("orders_view", "orders_pod"))
                .with_view(view("customers_view", "customers"))
                .build();
            let runtime = Arc::new(crate::Runtime::builder().with_app(app).build().await);
            let accelerator = count_initializations(&runtime).await;
            let writes = accelerator.written_by_another_instance();
            Arc::clone(&runtime).set_components_initializing().await;
            tokio::time::timeout(
                Duration::from_secs(60),
                Arc::clone(&runtime).load_datasets(),
            )
            .await
            .expect("startup ends while the other instance writes orders");
            let exists = |table: &str| runtime.df.table_exists(&TableReference::bare(table));
            assert!(exists("customers"), "startup waits for customers");
            assert!(!exists("customers_copy"));
            assert!(!runtime.df.table_exists(&orders()));
            assert!(
                orders_await_their_writer(&runtime),
                "{:?}",
                status_of_orders(&runtime)
            );

            let registered = async |tables: &[&str]| {
                let registered =
                    test_framework::utils::wait_until_true(Duration::from_secs(30), || async {
                        tables.iter().all(|table| exists(table))
                    })
                    .await;
                assert!(registered, "{tables:?} must load");
            };
            registered(&["customers_view", "customers_pod"]).await;
            pass_an_attempt(&accelerator).await;
            writes.send_replace(true);
            registered(&["orders", "orders_pod", "orders_view", "customers_copy"]).await;
            runtime.status.mark_shutdown();
        }

        /// Asked for while an edit is applied that turns the acceleration off, and whose
        /// connector cannot be built.
        #[tokio::test]
        async fn a_dataset_asked_for_during_an_edit_that_cannot_load_is_loaded_once_it_can() {
            let edit = Arc::new(Reopening::default());
            register_connector_factory(
                "asked_during",
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::clone(&edit),
                }),
            )
            .await;
            edit.unreachable.store(true, Ordering::SeqCst);
            let (runtime, _reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let applying = runtime.dataset_loads.begin_change();
            runtime.dataset_loads.supersede(&orders()).await;
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                pass_a_retry().await;
            }
            *runtime.app.write().await = Some(Arc::new(
                app::AppBuilder::new("writer_change_reload")
                    .with_dataset(spicepod_dataset("asked_during:any", "orders"))
                    .build(),
            ));
            applying.installed();
            for _ in 0..3 {
                pass_a_retry().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert!(!runtime.df.table_exists(&orders()));

            edit.unreachable.store(false, Ordering::SeqCst);
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            assert!(edit.reads.load(Ordering::SeqCst) > 0);
            runtime.status.mark_shutdown();
        }

        /// A runtime in which the reopening of `orders` was put off, its table still
        /// registered, because a Spicepod change to it had begun.
        async fn put_off_by_an_edit() -> (
            Arc<crate::Runtime>,
            tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
            crate::init::dataset_loads::DatasetChange,
        ) {
            let (runtime, _reopening) = serving_orders_and(&["customers"]).await;
            let customers = TableReference::bare("customers");
            expect_rows_in(&runtime, "customers").await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let served = runtime.df.capture_table_instance(&orders()).await;
            let other = runtime.df.capture_table_instance(&customers).await;
            let applying = runtime.dataset_loads.begin_change();
            runtime.dataset_loads.supersede(&orders()).await;
            // Handled in this order.
            for name in [orders(), customers] {
                changes
                    .send(WriterRoleChange::Dataset(name))
                    .expect("the reload loop runs");
            }
            let put_off =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.df.table_instance_is_current(&other).await
                })
                .await;
            assert!(put_off, "premise: orders must be put off");
            assert!(runtime.df.table_instance_is_current(&served).await);
            (runtime, changes, applying)
        }

        /// A sink has no table until its first write, and is loaded all the same.
        #[tokio::test]
        async fn a_dataset_edited_into_a_sink_is_not_loaded_again_before_its_first_write() {
            let (runtime, _changes, applying) = put_off_by_an_edit().await;
            let accelerator = count_initializations(&runtime).await;
            // With a table to replace, the edit would register one.
            unregister_orders(&runtime).await;
            let mut app = App::clone(&app_with_orders("sink", None));
            app.datasets[0].access = spicepod::component::access::AccessMode::ReadWrite;
            assert!(Arc::clone(&runtime).apply_app(Arc::new(app)).await);
            drop(applying);
            let parked =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    runtime.df.awaits_first_use(&orders()).await
                        && !runtime.dataset_loads.is_active(&orders())
                })
                .await;
            assert!(parked, "premise: {:?}", status_of_orders(&runtime));
            assert!(!runtime.df.table_exists(&orders()));

            let initialized = accelerator.init_calls();
            for _ in 0..3 {
                pass_a_retry().await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert_eq!(accelerator.init_calls(), initialized);
            let parked =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    runtime.df.awaits_first_use(&orders()).await
                })
                .await;
            assert!(parked, "{:?}", status_of_orders(&runtime));
            runtime.status.mark_shutdown();
        }

        /// The table a reopening was put off for can be gone by the time it is tried again.
        #[tokio::test]
        async fn a_dataset_whose_table_a_given_up_edit_removed_is_loaded_again() {
            let (runtime, _changes, applying) = put_off_by_an_edit().await;
            unregister_orders(&runtime).await;
            drop(applying);
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            runtime.status.mark_shutdown();
        }

        /// Regression test for #18466. An acceleration that is not valid is not unloaded.
        #[tokio::test]
        async fn a_dataset_removed_after_an_invalid_edit_stays_removed() {
            let (runtime, reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            let reopenings = tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let source = reopening.source.lock().await;
            let reads = reopening.reads.load(Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let loading =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reopening.reads.load(Ordering::SeqCst) > reads
                })
                .await;
            assert!(loading, "premise: orders must be loading again");

            let mut invalid = App::clone(&app_with_orders(&reopening.source_at("any"), None));
            invalid.datasets[0]
                .acceleration
                .as_mut()
                .expect("an acceleration")
                .refresh_check_interval = Some("nonsense".to_string());
            let invalid = Arc::new(invalid);
            assert!(runtime.declared_dataset(&invalid, &orders()).is_none());
            for app in [
                invalid,
                Arc::new(app::AppBuilder::new("writer_change_reload").build()),
            ] {
                assert!(Arc::clone(&runtime).apply_app(app).await);
            }
            drop(source);
            drop(changes);
            tokio::time::timeout(Duration::from_secs(60), reopenings)
                .await
                .expect("the reopening must end")
                .expect("the reload loop does not panic");
            assert!(!runtime.df.table_exists(&orders()));
            assert!(!runtime.dataset_loads.is_active(&orders()));
            assert_eq!(
                status_of_orders(&runtime),
                Some(status::ComponentStatus::Disabled)
            );
            runtime.status.mark_shutdown();
        }

        /// Recreating an acceleration deletes its stored rows, so it is done once.
        #[tokio::test]
        async fn a_recreated_dataset_whose_edit_is_refused_is_not_recreated_again() {
            let (runtime, reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let accelerator = count_initializations(&runtime).await;
            let app = runtime.read_app().await.expect("an app is installed");
            let dataset = runtime
                .declared_dataset(&app, &orders())
                .expect("orders is declared");
            let connector = runtime
                .load_dataset_connector(Arc::clone(&dataset))
                .await
                .expect("a connector");
            let source = reopening.source.lock().await;
            let reads = reopening.reads.load(Ordering::SeqCst);
            let reload = tokio::spawn({
                let runtime = Arc::clone(&runtime);
                async move {
                    let recreate = LoadAgain::Anew {
                        connector,
                        recreate: true,
                    };
                    runtime
                        .load_again_if_unchanged(&dataset, None, recreate)
                        .await
                }
            });
            let loading =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    reopening.reads.load(Ordering::SeqCst) > reads
                })
                .await;
            assert!(loading, "premise: orders must be loading again");
            assert_eq!(accelerator.init_calls(), 1);

            accelerator.fail_next_init();
            let edit = app_with_orders(&reopening.source_at("other"), None);
            assert!(Arc::clone(&runtime).apply_app(edit).await);
            assert_eq!(accelerator.init_calls(), 2);
            drop(source);
            assert_eq!(
                reload.await.expect("the reload does not panic"),
                LoadedAgain::Unloaded { recreate: false }
            );
            assert!(!runtime.df.table_exists(&orders()));
            runtime.status.mark_shutdown();
        }

        /// With no table registered, nothing else asks for the dataset to be reopened.
        #[tokio::test]
        async fn an_unregistered_dataset_whose_connector_cannot_be_built_is_tried_again() {
            let (runtime, reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            reopening.unreachable.store(true, Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let failed =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    matches!(
                        status_of_orders(&runtime),
                        Some(status::ComponentStatus::Error(_))
                    )
                })
                .await;
            assert!(failed, "premise: {:?}", status_of_orders(&runtime));
            reopening.unreachable.store(false, Ordering::SeqCst);
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if ids(&runtime).await == Ok(vec![1, 2, 3]) {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(loaded, "{:?}", status_of_orders(&runtime));
            runtime.status.mark_shutdown();
        }

        /// Startup keeps the bootstrap of every dataset until all of them have loaded,
        /// which one whose source never answers prevents.
        #[tokio::test]
        async fn a_full_reload_does_not_wait_for_a_bootstrap_that_was_used() {
            let (runtime, _reopening) = serving_orders().await;
            unregister_orders(&runtime).await;
            let used = runtime.df.awaiting_accelerator_reinitialization(&orders());
            assert!(!used.is_revoked());
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            expect_orders(&runtime).await;
            assert!(used.is_revoked());
            runtime.status.mark_shutdown();
        }

        /// What is tried again later must not hold the runtime meanwhile
        /// ([`crate::Runtime::reload_on_writer_changes`]).
        #[tokio::test]
        async fn a_reopening_put_off_does_not_keep_the_runtime_alive() {
            let (runtime, reopening) = serving_orders().await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let served = runtime.df.capture_table_instance(&orders()).await;
            let _permit = runtime
                .df
                .permit_to_replace(&orders(), &served)
                .await
                .expect("the runtime is not shutting down")
                .expect("nothing else is replacing orders");
            let held = Arc::strong_count(&runtime);
            let reads = reopening.reads.load(Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let put_off =
                test_framework::utils::wait_until_true(Duration::from_secs(10), || async {
                    reopening.reads.load(Ordering::SeqCst) > reads
                        && Arc::strong_count(&runtime) <= held
                })
                .await;
            assert!(
                put_off,
                "{} held it before, {} while the reopening is put off",
                held,
                Arc::strong_count(&runtime)
            );
            assert!(runtime.df.table_instance_is_current(&served).await);
            runtime.status.mark_shutdown();
        }

        /// An edit that is refused leaves the dataset as it was, so a reopening it
        /// lands in must still end with the old definition loaded.
        #[tokio::test]
        async fn a_dataset_whose_edit_is_refused_while_it_reopens_is_still_loaded() {
            for (refusal, edited) in [Refusal::Preflight, Refusal::Engine, Refusal::Invalid]
                .into_iter()
                .flat_map(|refusal| {
                    every_edit()
                        .into_iter()
                        .map(move |edited| (refusal, edited))
                })
            {
                let (runtime, reopening) = serving_for(edited).await;
                let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
                tokio::spawn(crate::Runtime::reload_on_writer_changes(
                    Arc::downgrade(&runtime),
                    requests,
                ));
                let served = runtime.df.capture_table_instance(&orders()).await;
                let refused = refused_edit(refusal, &reopening);
                assert_eq!(
                    runtime.declared_dataset(&refused, &orders()).is_none(),
                    refusal == Refusal::Invalid
                );

                apply_while_orders_reopens(&runtime, &reopening, &changes, refused, edited).await;
                assert!(
                    runtime.dataset_loads.standing(&orders()).is_some(),
                    "premise: the edit must be refused ({refusal:?})"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
                reopening.unreadable.store(false, Ordering::SeqCst);
                let reopened =
                    test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                        if !runtime.df.table_instance_is_current(&served).await
                            && ids(&runtime).await == Ok(vec![1, 2, 3])
                        {
                            return true;
                        }
                        pass_a_retry().await;
                        false
                    })
                    .await;
                assert!(
                    reopened,
                    "{refusal:?}, {edited:?}: {:?}, {:?}",
                    ids(&runtime).await,
                    status_of_orders(&runtime)
                );
                runtime.status.mark_shutdown();
            }
        }

        /// While a Spicepod change to a dataset is applied, its table may be the
        /// new one though the installed app is the old one, so it is not reopened
        /// until then. A change to other datasets does not hold it back.
        #[tokio::test]
        async fn a_dataset_does_not_reopen_while_a_spicepod_change_is_applied() {
            let (runtime, reopening) = serving_orders().await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let served = runtime.df.capture_table_instance(&orders()).await;
            let setups = reopening.setups.load(Ordering::SeqCst);

            let applying = runtime.dataset_loads.begin_change();
            runtime
                .dataset_loads
                .supersede(&TableReference::bare("another"))
                .await;
            assert!(!runtime.dataset_loads.is_changing(&orders()));
            runtime.dataset_loads.supersede(&orders()).await;
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                pass_a_retry().await;
            }
            assert_eq!(reopening.setups.load(Ordering::SeqCst), setups);
            drop(applying);

            let reopened =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.df.table_instance_is_current(&served).await
                })
                .await;
            assert!(reopened, "the dataset must reopen after the change");
            expect_orders(&runtime).await;
            runtime.status.mark_shutdown();
        }

        /// The table registered before a change of writer may still write: an
        /// instance that lost its lease only while its location could not be
        /// reached holds it again, and writes on. The reload therefore hands
        /// that table over to its replacement, so it admits no write once the
        /// replacement has read the stored state; a write committed through
        /// it after that would be stored, and missing from what the
        /// replacement serves.
        #[tokio::test]
        async fn a_change_of_writer_hands_the_registered_table_over_to_its_replacement() {
            let (runtime, _reopening) = serving_orders().await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            let served = runtime.df.capture_table_instance(&orders()).await;
            let registered = {
                let provider = runtime
                    .df
                    .get_accelerated_table_provider("orders")
                    .await
                    .expect("orders is accelerated");
                spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
                    provider.as_ref(),
                    spice_table::LayerWalk::Read,
                )
                .expect("orders is served by an accelerated table")
                .get_accelerator()
            };
            let replaced = spice_table::find_concrete::<cayenne::CayenneTableProvider>(
                registered.as_ref(),
                spice_table::LayerWalk::Write,
            )
            .expect("orders is accelerated by a Cayenne table");
            assert!(
                !replaced.is_handed_over(),
                "premise: the registered table admits writes before the reload"
            );

            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let reopened =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.df.table_instance_is_current(&served).await
                })
                .await;
            assert!(reopened, "the dataset must reopen for the change of writer");
            assert!(
                replaced.is_handed_over(),
                "the table the reload replaced must have handed the dataset over to its replacement"
            );
            expect_orders(&runtime).await;

            runtime.status.mark_shutdown();
        }

        /// A `localpod` dataset with no acceleration reads the table its parent
        /// had registered when it loaded. A change of writer replaces that
        /// table, so the datasets that read it, directly or through one another,
        /// move to its replacement, and no query finds them missing meanwhile.
        #[tokio::test]
        async fn a_change_of_writer_moves_the_datasets_that_read_the_replaced_table() {
            const READERS: [&str; 2] = ["reader", "readers_reader"];
            let mut monitored = spicepod_dataset("localpod:orders", "reader");
            monitored.check_availability_interval = Some("1h".to_string());
            let (runtime, reopening) = serving(vec![
                spicepod_dataset("localpod:reader", "readers_reader"),
                monitored,
            ])
            .await;
            let (changes, first) = writer_changes_of(&runtime, &READERS).await;
            let stop = tokio_util::sync::CancellationToken::new();
            let queries = tokio::spawn({
                let (runtime, stop) = (Arc::clone(&runtime), stop.clone());
                async move {
                    let mut answered = 0;
                    while !stop.is_cancelled() {
                        for name in READERS {
                            if let Err(error) = ids_of(&runtime, name).await {
                                panic!("{name}: {error}");
                            }
                            answered += 1;
                            // The test has one thread, which these queries need not yield.
                            tokio::task::yield_now().await;
                        }
                    }
                    answered
                }
            });

            // The parent does not reopen: its table stays, and so do its readers.
            reopening.unreadable.store(true, Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let failed =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    matches!(
                        status_of_orders(&runtime),
                        Some(status::ComponentStatus::Error(_))
                    )
                })
                .await;
            assert!(failed, "premise: {:?}", status_of_orders(&runtime));
            for name in ["orders", "reader", "readers_reader"] {
                assert!(
                    Arc::ptr_eq(&first, &table_under(&runtime, name).await),
                    "{name} must keep the table while its replacement cannot open"
                );
            }

            reopening.unreadable.store(false, Ordering::SeqCst);
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let moved = test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                let now = table_under(&runtime, "orders").await;
                !Arc::ptr_eq(&first, &now)
                    && Arc::ptr_eq(&now, &table_under(&runtime, "reader").await)
                    && Arc::ptr_eq(&now, &table_under(&runtime, "readers_reader").await)
            })
            .await;
            stop.cancel();
            let answered = queries.await.expect("no query may fail");
            assert!(moved, "the readers must move to the table that replaced it");
            let reader = TableReference::bare("reader");
            let monitor = runtime.datasets_health_monitor().expect("a monitor");
            let checks_what_it_reads =
                test_framework::utils::wait_until_true(Duration::from_secs(10), || async {
                    let registered = runtime.df.get_table(&reader).await;
                    let checked = monitor.monitored_table("reader").await;
                    matches!((registered, checked), (Some(a), Some(b)) if Arc::ptr_eq(&a, &b))
                })
                .await;
            assert!(
                checks_what_it_reads,
                "the availability of the reader must be checked on the table it reads now"
            );
            expect_orders(&runtime).await;
            for name in READERS {
                assert_eq!(ids_of(&runtime, name).await, Ok(vec![1, 2, 3]), "{name}");
            }
            assert!(answered > 0, "premise: queries ran meanwhile");

            runtime.status.mark_shutdown();
        }

        /// A refused edit leaves a reader on the parent it was loaded over, so a change
        /// of writer moves it with that parent, not with the one the edit names.
        #[tokio::test]
        async fn a_reader_whose_edit_was_refused_follows_the_parent_it_was_loaded_over() {
            let (runtime, _reopening) = serve_as(crate::config::Role::Sidecar, |reopening| {
                vec![
                    accelerated_dataset(&reopening.source_at("any"), "other"),
                    accelerated_dataset(&reopening.source_at("any"), "orders"),
                    spicepod_dataset("localpod:other", "reads_other"),
                    spicepod_dataset("localpod:orders", "accelerated"),
                    spicepod_dataset("localpod:orders", "invalid"),
                    spicepod_dataset("localpod:orders", "unedited"),
                ]
            })
            .await;
            let (changes, first) = writer_changes_of(&runtime, &["unedited"]).await;
            let other = table_under(&runtime, "other").await;
            assert!(!Arc::ptr_eq(&first, &other), "two parents");

            let mut edited = runtime.read_app().await.expect("an app").as_ref().clone();
            for dataset in &mut edited.datasets {
                match dataset.name.as_str() {
                    "reads_other" => {
                        dataset.from = "localpod:orders".to_string();
                        dataset.vectors = Some(spicepod::vector::VectorStore {
                            enabled: true,
                            engine: Some("s3_vectors".to_string()),
                            ..Default::default()
                        });
                    }
                    "accelerated" => {
                        dataset.acceleration = Some(spicepod::acceleration::Acceleration {
                            enabled: true,
                            engine: Some("cayenne".to_string()),
                            params: Some(spicepod::param::Params::from_string_map(
                                [("cayenne_s3_zone_ids".to_string(), "usw2-az1".to_string())]
                                    .into(),
                            )),
                            ..Default::default()
                        });
                    }
                    "invalid" => {
                        dataset.check_availability_interval = Some("soon".to_string());
                    }
                    _ => {}
                }
            }
            Arc::clone(&runtime).apply_app(Arc::new(edited)).await;
            for (name, table) in [
                ("reads_other", &other),
                ("accelerated", &first),
                ("invalid", &first),
            ] {
                assert!(
                    runtime
                        .dataset_loads
                        .standing(&TableReference::bare(name))
                        .is_some(),
                    "the edit of {name} must be refused"
                );
                assert!(Arc::ptr_eq(table, &table_under(&runtime, name).await));
            }

            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            assert!(leaves(&runtime, "unedited", &first).await);
            // Every reader is moved in one pass; let it end.
            drop(runtime.apply_app_lock.lock().await);
            let replaced = table_under(&runtime, "orders").await;
            assert!(!Arc::ptr_eq(&replaced, &first));
            let mut reads = Vec::new();
            for name in ["reads_other", "accelerated", "invalid", "unedited"] {
                let table = table_under(&runtime, name).await;
                let parent = [
                    ("other", &other),
                    ("orders", &replaced),
                    ("replaced", &first),
                ]
                .into_iter()
                .find(|(_, parent)| Arc::ptr_eq(parent, &table));
                reads.push((name, parent.map_or("another table", |(parent, _)| parent)));
            }
            assert_eq!(
                reads,
                [
                    ("reads_other", "other"),
                    ("accelerated", "orders"),
                    ("invalid", "orders"),
                    ("unedited", "orders"),
                ]
            );
            runtime.status.mark_shutdown();
        }

        /// A parent left with no table is loaded anew after a change of writer, at
        /// once or by the retries that follow a failed attempt. The datasets that read
        /// the table it had must move to the new one either way.
        #[tokio::test]
        async fn a_parent_that_is_loaded_anew_moves_the_datasets_that_read_its_table() {
            for first_attempt_fails in [false, true] {
                let (runtime, reopening) =
                    serving(vec![spicepod_dataset("localpod:orders", "reader")]).await;
                let (changes, first) = writer_changes_of(&runtime, &["reader"]).await;
                unregister_orders(&runtime).await;
                assert!(
                    Arc::ptr_eq(&first, &table_under(&runtime, "reader").await),
                    "premise: the reader keeps the table of its parent"
                );
                reopening
                    .unreadable
                    .store(first_attempt_fails, Ordering::SeqCst);
                changes
                    .send(WriterRoleChange::Dataset(orders()))
                    .expect("the reload loop runs");
                if first_attempt_fails {
                    let retrying =
                        test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                            runtime.dataset_loads.is_active(&orders())
                                && reopening.setups.load(Ordering::SeqCst) > 1
                        })
                        .await;
                    assert!(retrying, "premise: {:?}", status_of_orders(&runtime));
                    assert!(!runtime.df.table_exists(&orders()), "premise");
                    reopening.unreadable.store(false, Ordering::SeqCst);
                }
                expect_orders(&runtime).await;
                assert!(
                    leaves(&runtime, "reader", &first).await,
                    "the reader must move, first attempt fails: {first_attempt_fails}"
                );
                assert!(Arc::ptr_eq(
                    &table_under(&runtime, "orders").await,
                    &table_under(&runtime, "reader").await
                ));
                assert_eq!(ids_of(&runtime, "reader").await, Ok(vec![1, 2, 3]));
                runtime.status.mark_shutdown();
            }
        }

        /// Starts the reload loop over `runtime`, serving `orders` and the datasets
        /// `names`, which read its table.
        async fn writer_changes_of(
            runtime: &Arc<crate::Runtime>,
            names: &[&str],
        ) -> (
            tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
            Arc<dyn TableProvider>,
        ) {
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    names
                        .iter()
                        .all(|name| runtime.df.table_exists(&TableReference::bare(*name)))
                })
                .await;
            assert!(loaded, "the readers must load");
            let first = table_under(runtime, "orders").await;
            for name in names {
                assert!(
                    Arc::ptr_eq(&first, &table_under(runtime, name).await),
                    "premise: {name} reads the table of orders"
                );
            }
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(runtime),
                requests,
            ));
            (changes, first)
        }

        /// Waits for `name` to read a table other than `first`.
        async fn leaves(
            runtime: &crate::Runtime,
            name: &str,
            first: &Arc<dyn TableProvider>,
        ) -> bool {
            test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                !Arc::ptr_eq(first, &table_under(runtime, name).await)
            })
            .await
        }

        /// A Spicepod change that is applied while the parent reopens gives a
        /// dataset that read the parent's table another source. The change of
        /// writer moves the datasets as the Spicepod defines them once it is
        /// applied, so it leaves that dataset alone.
        #[tokio::test]
        async fn a_dataset_that_stopped_reading_the_replaced_table_is_not_moved() {
            let (runtime, reopening) = serving(vec![
                spicepod_dataset("localpod:orders", "edited"),
                spicepod_dataset("localpod:orders", "reader"),
            ])
            .await;
            let (changes, first) = writer_changes_of(&runtime, &["edited", "reader"]).await;

            let applying = runtime.apply_app_lock.lock().await;
            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            assert!(
                leaves(&runtime, "orders", &first).await,
                "premise: the parent reopens while the change is applied"
            );
            // Long enough for a move that does not wait for the change.
            tokio::time::sleep(Duration::from_millis(500)).await;
            for name in ["edited", "reader"] {
                assert!(
                    Arc::ptr_eq(&first, &table_under(&runtime, name).await),
                    "{name} must not move while the change is applied"
                );
            }
            let edited = TableReference::bare("edited");
            let source: Arc<dyn TableProvider> =
                Arc::new(datafusion::datasource::empty::EmptyTable::new(Arc::new(
                    arrow::datatypes::Schema::empty(),
                )));
            runtime
                .df
                .ctx
                .deregister_table(edited.clone())
                .expect("the previous definition is removed");
            runtime
                .df
                .ctx
                .register_table(edited.clone(), Arc::clone(&source))
                .expect("the new definition is loaded");
            {
                let mut app = runtime.app.write().await;
                let mut new_app = app.as_deref().expect("an app").clone();
                for dataset in &mut new_app.datasets {
                    if dataset.name == "edited" {
                        dataset.from = format!("{}:any", reopening.connector);
                    }
                }
                *app = Some(Arc::new(new_app));
            }
            drop(applying);

            assert!(
                leaves(&runtime, "reader", &first).await,
                "the dataset that still reads the parent must move"
            );
            let registered = runtime.df.get_table(&edited).await.expect("edited");
            assert!(
                Arc::ptr_eq(&source, &registered),
                "the dataset must keep the table of its new definition"
            );

            runtime.status.mark_shutdown();
        }

        /// Reads the table of `orders`, and returns it once a change of writer
        /// has replaced it and moved `reader`.
        struct ReadsBeforeTheChange {
            /// The table to register for `orders` before reading it.
            removed: Option<Arc<dyn TableProvider>>,
            runtime: Arc<crate::Runtime>,
            changes: tokio::sync::mpsc::UnboundedSender<WriterRoleChange>,
            first: Arc<dyn TableProvider>,
        }

        impl std::fmt::Debug for ReadsBeforeTheChange {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("ReadsBeforeTheChange")
                    .finish_non_exhaustive()
            }
        }

        #[async_trait]
        impl DataConnector for ReadsBeforeTheChange {
            fn as_any(&self) -> &dyn Any {
                self
            }

            async fn read_provider(
                &self,
                _context: &dyn crate::dataconnector::ConnectorContext,
                _dataset: &DatasetSpec,
            ) -> DataConnectorResult<Arc<dyn TableProvider>> {
                if let Some(removed) = &self.removed {
                    self.runtime
                        .df
                        .ctx
                        .register_table(orders(), Arc::clone(removed))
                        .expect("orders is registered again");
                }
                let read = self.runtime.df.get_table(&orders()).await.expect("orders");
                self.changes
                    .send(WriterRoleChange::Dataset(orders()))
                    .expect("the reload loop runs");
                assert!(
                    leaves(&self.runtime, "reader", &self.first).await,
                    "premise: the change moves the dataset that has loaded"
                );
                Ok(read)
            }
        }

        /// A dataset may be part way through loading while its parent's table is
        /// replaced: it holds the table that was replaced, and registers it
        /// afterwards. It must move as well, or nothing would move it later.
        #[tokio::test]
        async fn a_dataset_that_loads_while_its_parent_is_replaced_moves_afterwards() {
            a_dataset_loads_while_its_parent_is_replaced(false).await;
        }

        /// The parent may also be unregistered when the load begins, as while it
        /// is loaded anew.
        #[tokio::test]
        async fn a_dataset_that_starts_loading_without_its_parent_moves_afterwards() {
            a_dataset_loads_while_its_parent_is_replaced(true).await;
        }

        async fn a_dataset_loads_while_its_parent_is_replaced(starts_without_it: bool) {
            // The move comes to `loading` before `reader`.
            let (runtime, _reopening) = serving(vec![
                spicepod_dataset("localpod:orders", "loading"),
                spicepod_dataset("localpod:orders", "reader"),
            ])
            .await;
            let (changes, first) = writer_changes_of(&runtime, &["loading", "reader"]).await;
            let loading = TableReference::bare("loading");
            runtime
                .df
                .ctx
                .deregister_table(loading.clone())
                .expect("the dataset is not registered yet");
            let app = runtime.read_app().await.expect("an app");
            let dataset = Arc::clone(&runtime)
                .get_valid_datasets(&app, LogErrors(false))
                .into_iter()
                .find(|ds| ds.name == loading)
                .expect("loading");
            let removed = if starts_without_it {
                runtime
                    .df
                    .ctx
                    .deregister_table(orders())
                    .expect("the parent is not registered")
            } else {
                None
            };
            assert_eq!(removed.is_some(), starts_without_it, "premise");
            let connector = ReadsBeforeTheChange {
                removed,
                runtime: Arc::clone(&runtime),
                changes,
                first: Arc::clone(&first),
            };
            Arc::clone(&runtime)
                .register_loaded_dataset(
                    dataset,
                    Arc::new(connector),
                    None,
                    BootstrapStatus::None.into(),
                    None,
                )
                .await
                .expect("the dataset loads");

            assert!(
                leaves(&runtime, "loading", &first).await,
                "the dataset must move once its load has registered it"
            );
            assert_eq!(ids_of(&runtime, "loading").await, Ok(vec![1, 2, 3]));

            runtime.status.mark_shutdown();
        }

        /// Loads `orders` accelerated in a shared location while this instance
        /// takes it over `at` some point of the first open. The engine takes no
        /// write from a table opened before that, so the dataset must be opened
        /// once more, and no more often, to load its rows. A request for that
        /// before the first table is registered would end its load instead.
        async fn a_dataset_taken_over_while_it_opens_is_opened_again(at: TakeoverAt) {
            let takeover = Takeover::new(at);
            // The registry is shared by every test of the process.
            let connector = format!("taken_over_{at:?}").to_lowercase();
            register_connector_factory(
                &connector,
                Arc::new(ReopeningConnectorFactory {
                    reopening: Arc::new(Reopening {
                        takeover: Some(Arc::clone(&takeover)),
                        ..Reopening::default()
                    }),
                }),
            )
            .await;
            let directory = tempfile::tempdir().expect("state location");
            let app = app_with_shared_orders(&format!("{connector}:any"), directory.path());
            let runtime = Arc::new(crate::Runtime::builder().with_app(app).build().await);
            runtime
                .accelerator_engine_registry
                .register_accelerator_engine(
                    Engine::Cayenne,
                    Arc::new(
                        FlakyInitAccelerator::new(Arc::new(
                            accelerator_cayenne::CayenneAccelerator::new(),
                        ))
                        .with_takeover(Arc::clone(&takeover)),
                    ),
                )
                .await;
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                runtime
                    .df
                    .take_writer_role_changes()
                    .expect("nothing else handles the changes of writer"),
            ));
            Arc::clone(&runtime).set_components_initializing().await;
            tokio::time::timeout(
                Duration::from_secs(60),
                Arc::clone(&runtime).load_datasets(),
            )
            .await
            .expect("the first load must end");

            let one_replaced = [(false, false), (true, true)];
            let loaded =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    if takeover.opened() == one_replaced && ids(&runtime).await == Ok(vec![1, 2, 3])
                    {
                        return true;
                    }
                    pass_a_retry().await;
                    false
                })
                .await;
            assert!(
                loaded,
                "orders must load: {:?}, tables opened, with whether each takes writes and runs maintenance: {:?}",
                ids(&runtime).await,
                takeover.opened()
            );

            let reopened = runtime.df.capture_table_instance(&orders()).await;
            for _ in 0..3 {
                pass_a_retry().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_eq!(
                takeover.opened(),
                one_replaced,
                "the table opened after the takeover must stay"
            );
            assert!(runtime.df.table_instance_is_current(&reopened).await);
            assert_eq!(
                status_of_orders(&runtime),
                Some(status::ComponentStatus::Ready)
            );

            runtime.status.mark_shutdown();
        }

        #[tokio::test]
        async fn a_takeover_while_a_dataset_opens_opens_it_again() {
            a_dataset_taken_over_while_it_opens_is_opened_again(TakeoverAt::DuringOpen).await;
        }

        #[tokio::test]
        async fn a_takeover_right_after_a_dataset_opened_opens_it_again() {
            a_dataset_taken_over_while_it_opens_is_opened_again(TakeoverAt::BeforeRoleIsRead).await;
        }

        #[tokio::test]
        async fn a_takeover_once_the_role_was_read_opens_the_dataset_again() {
            a_dataset_taken_over_while_it_opens_is_opened_again(TakeoverAt::AfterRoleIsRead).await;
        }

        #[tokio::test]
        async fn a_takeover_while_a_dataset_is_registered_opens_it_again() {
            a_dataset_taken_over_while_it_opens_is_opened_again(TakeoverAt::WhileRegistering).await;
        }

        /// A failure no retry clears falls back to a full reload, which reports
        /// it in place of a table built from other settings.
        #[tokio::test]
        async fn a_dataset_that_can_never_reopen_falls_back_to_a_full_reload() {
            let (runtime, reopening) = serving_orders().await;
            let (changes, requests) = tokio::sync::mpsc::unbounded_channel();
            tokio::spawn(crate::Runtime::reload_on_writer_changes(
                Arc::downgrade(&runtime),
                requests,
            ));
            *runtime.app.write().await = Some(app_with_orders(
                &reopening.source_at("any"),
                Some("not_in_the_source_schema"),
            ));

            changes
                .send(WriterRoleChange::Dataset(orders()))
                .expect("the reload loop runs");
            let unregistered =
                test_framework::utils::wait_until_true(Duration::from_secs(60), || async {
                    !runtime.df.table_exists(&orders())
                        && matches!(
                            status_of_orders(&runtime),
                            Some(status::ComponentStatus::Error(_))
                        )
                })
                .await;
            assert!(
                unregistered,
                "the full reload must unregister the table and report the failure: {:?}",
                status_of_orders(&runtime)
            );

            runtime.status.mark_shutdown();
        }

        #[tokio::test]
        async fn queries_of_a_dataset_with_no_table_fail_until_it_reopens() {
            let runtime = Runtime::builder().build().await;
            assert_eq!(
                runtime.queries_until_reopen(&orders()).await,
                QueriesUntilReopen::Refused
            );
        }

        #[tokio::test]
        async fn queries_of_a_table_that_has_not_loaded_fail_until_it_reopens() {
            let (runtime, _reopening) = serving_orders().await;
            let table = runtime
                .df
                .get_accelerated_table_provider("orders")
                .await
                .expect("an accelerated table");
            let refresher =
                spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
                    table.as_ref(),
                    spice_table::LayerWalk::Read,
                )
                .expect("orders is accelerated")
                .refresher();
            for (loaded, queries) in [
                (true, QueriesUntilReopen::MayBeStale),
                (false, QueriesUntilReopen::Refused),
            ] {
                refresher.set_initial_load_completed(loaded);
                assert_eq!(ids(&runtime).await.is_ok(), loaded);
                assert_eq!(runtime.queries_until_reopen(&orders()).await, queries);
            }
        }

        #[test]
        fn the_reopen_warning_says_what_queries_get() {
            let cause = Error::UnableToCreateAcceleratedTable {
                dataset: orders(),
                source: Box::new(crate::datafusion::Error::AccelerationRegistration {
                    source: "the log is reading its state back; retry shortly.".into(),
                }),
            };
            for (queries, impact) in [
                (
                    QueriesUntilReopen::MayBeStale,
                    "its queries may return stale rows, or fail while the state location does not respond",
                ),
                (
                    QueriesUntilReopen::Refused,
                    "its queries fail until it reopens",
                ),
            ] {
                assert_eq!(
                    dataset_reopen_warning(&orders(), queries, &cause),
                    format!(
                        "Failed to reopen dataset 'orders', so {impact}. Its refresh is paused until it reopens. Spice retries every 15 seconds. Cause: {}. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
                        cause.to_string().trim_end_matches('.')
                    )
                );
            }
        }
    }
}
