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

//! A representation of a federated table in Spice.
//!
//! A federated table is mainly just a wrapper around an `Arc<dyn TableProvider>`. However,
//! in the event that we cannot connect to the table provider, we can create a task
//! to keep trying to connect to the table provider until it is available.
//!
//! Combined with the ability to retrieve the schema of the table from an existing acceleration,
//! this allows us to register accelerated tables and serve data from them while waiting
//! for the table provider to become available.
//!
//! Unlike the `AcceleratedTable` struct, this struct does not implement the `TableProvider` trait itself.
//! It only provides a way to get the underlying table provider and schema.

use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use crate::table_provider_with_spicepod_metadata;
use arrow::datatypes::SchemaRef;
use arrow_tools::schema::stored_schema_difference;
use arrow_tools::schema_evolution::{self, EvolutionContext, SchemaEvolution};
use arrow_tools::type_rewrite::TypeRewriteRules;
use datafusion::catalog::TableProvider;
use datafusion::common::{Constraints, DataFusionError};
use tokio::sync::{Mutex, Notify, oneshot, watch};
use tokio_util::sync::CancellationToken;
use util::fibonacci_backoff::{Backoff, FibonacciBackoffBuilder};

use crate::refresh_source::RefreshSource;
use async_trait::async_trait;

#[cfg(test)]
mod registration_tests;
pub mod retyping;

use data_connector_api::DataConnectorError;
use data_connector_api::federated::FederatedTableProvider;
use retyping::{OwnRetyping, StoredAcceleration};
use runtime_component::dataset::{DatasetSpec, OnSchemaChange, acceleration::RefreshMode};
use runtime_component::schema_evolution::{
    SCHEMA_EVOLUTION_DETECTED, SCHEMA_EVOLUTION_FAILED, dataset_constraint_columns,
    engine_supports_in_place_evolution, evolution_allowed, schema_evolution_labels,
    widening_plan_kind,
};
use util::tracers::OnceTracer;
use util::warn_once;

/// A [`TableProvider`] that always returns an error when scanned.
///
/// Used as a fallback when the deferred provider task exits without producing
/// a real table (e.g. during shutdown or after a task panic), so queries fail
/// explicitly rather than silently returning zero rows.
struct UnavailableTableProvider {
    schema: SchemaRef,
    constraints: Option<Constraints>,
    /// The error every scan returns.
    message: String,
}

impl UnavailableTableProvider {
    fn new(schema: SchemaRef, dataset_name: &str) -> Self {
        Self {
            schema,
            constraints: None,
            message: format!(
                "Data source unavailable for '{dataset_name}': the connection to the federated source could not be established. The runtime may be shutting down or the source is unreachable."
            ),
        }
    }

    /// The provider an `on_zero_results: use_source` fallback scans while the source
    /// has not been reached: the scan fails with `cause` at once instead of waiting for
    /// the connection to come back.
    fn fallback_source_unavailable(schema: SchemaRef, dataset_name: &str, cause: &str) -> Self {
        let cause = cause.trim_end_matches('.');
        Self {
            schema,
            constraints: None,
            message: format!(
                "Dataset {dataset_name} has no matching rows in its acceleration, and the `on_zero_results: use_source` fallback could not query the source: {cause}. Queries the existing acceleration can answer are still served from it; retry this query once the source is reachable."
            ),
        }
    }
}

impl std::fmt::Debug for UnavailableTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnavailableTableProvider").finish()
    }
}

#[async_trait::async_trait]
impl TableProvider for UnavailableTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> datafusion::datasource::TableType {
        datafusion::datasource::TableType::Base
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.constraints.as_ref()
    }

    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[datafusion::prelude::Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        Err(DataFusionError::Execution(self.message.clone()))
    }
}

#[derive(Debug)]
pub enum FederatedTable {
    // To optimize the common case where the table provider is available immediately.
    Immediate(Arc<dyn TableProvider>),

    // If the table provider is not available immediately, we wait for it to become
    // available and store it here.
    Deferred(DeferredTableProvider),
}

#[derive(Debug)]
pub struct DeferredTableProvider {
    /// The deferred task's result. Waiters await it in turn, under the lock.
    receiver: Mutex<oneshot::Receiver<Arc<dyn TableProvider>>>,
    table: OnceLock<Arc<dyn TableProvider>>,
    /// True when the deferred task failed to produce a real provider (e.g. was
    /// cancelled during shutdown or panicked) and [`FederatedTable::table_provider`]
    /// returned an [`UnavailableTableProvider`] as a fallback. Readiness paths can
    /// use [`FederatedTable::try_wait_table_provider`] to distinguish this case
    /// from a successful schema resolution without downcasting to the private
    /// fallback provider type.
    resolved_unavailable: AtomicBool,
    schema: SchemaRef,
    dataset_name: String,
    /// The primary key the acceleration was built with, recorded in its checkpoint;
    /// see [`FederatedTable::constraints`].
    constraints: Option<Constraints>,
    /// Set when `on_schema_change: fail` deferred this provider because of a
    /// detected source schema change; holds the actionable message that the
    /// registration path surfaces as the dataset's error status.
    schema_change_failure: Option<String>,
    /// True when the provider is deferred because its source has not been reached,
    /// rather than because a reached source's schema differs from the acceleration's;
    /// see [`FederatedTable::awaits_source`].
    awaits_source: bool,
    /// Becomes true the first time the background task reads the source, whether or
    /// not the schema it reports matches the acceleration's; see
    /// [`FederatedTable::wait_for_source_reached`].
    source_reached: watch::Receiver<bool>,
    /// The background task's failed attempts to get a provider from the source; see
    /// [`FederatedTable::fallback_table_provider`].
    failed_attempts: watch::Receiver<FailedAttempts>,
    /// Wakes the background task from its backoff to try the source again now.
    retry_now: Arc<Notify>,
    /// The source's provider, for a dataset registered to keep serving the rows its
    /// acceleration holds with refreshes paused because this Spice version reads a column
    /// as another type. Its search indexes are kept with the connector's provider: they
    /// are filled from the acceleration as it starts, and searches find them here.
    /// Nothing scans or refreshes from it. See [`FederatedTable::index_provider_sync_ref`].
    index_side: Arc<OnceLock<Arc<dyn TableProvider>>>,
}

/// The failed attempts of a [`DeferredTableProvider`]'s background task to get a
/// provider from its source.
#[derive(Debug, Clone, Default)]
struct FailedAttempts {
    /// How many attempts have failed.
    count: u64,
    /// When the last one failed, and why.
    last: Option<(Instant, String)>,
}

/// How long an `on_zero_results: use_source` fallback waits for an attempt to reach a
/// source that has not been reached yet. It matches the 30 second connection timeout
/// of the connection pools, which bounds the same fallback once the source has been
/// reached and then goes down.
const FALLBACK_SOURCE_WAIT: Duration = Duration::from_secs(30);

/// An attempt that failed this recently answers an `on_zero_results: use_source`
/// fallback without another, so a burst of fallbacks does not become a burst of
/// connection attempts.
const FALLBACK_RECENT_FAILURE: Duration = Duration::from_secs(1);

/// A resolved federated provider, or the fallback that errors on scan when the
/// deferred task finished without producing one; see
/// [`FederatedTable::try_wait_table_provider`].
pub type ProviderResolution =
    Result<Arc<dyn TableProvider>, (FederatedResolutionError, Arc<dyn TableProvider>)>;

impl DeferredTableProvider {
    /// The resolved provider, once the deferred task has produced one (or failed
    /// to, in which case the fallback that errors on scan).
    fn resolved(&self) -> Option<ProviderResolution> {
        let provider = Arc::clone(self.table.get()?);
        Some(if self.resolved_unavailable.load(Ordering::Acquire) {
            Err((FederatedResolutionError::Unavailable, provider))
        } else {
            Ok(provider)
        })
    }
}

/// Indicates why [`FederatedTable::try_wait_table_provider`] could not return a
/// successfully resolved federated [`TableProvider`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FederatedResolutionError {
    /// The deferred task finished without producing a real provider (cancelled
    /// during shutdown or panicked). Callers should treat this as "resolution
    /// did not succeed" rather than a live schema-resolved state.
    Unavailable,
}

impl DeferredTableProvider {
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn fallback_source_unavailable(&self, cause: &str) -> Arc<dyn TableProvider> {
        Arc::new(UnavailableTableProvider::fallback_source_unavailable(
            self.schema(),
            &self.dataset_name,
            cause,
        ))
    }
}

impl FederatedTable {
    /// Schema and constraints for a replicated acceleration, with no source provider.
    #[must_use]
    pub fn read_replica(
        schema: SchemaRef,
        constraints: Constraints,
        dataset_name: &str,
        recorded_address: &str,
    ) -> Self {
        Self::Immediate(Arc::new(UnavailableTableProvider {
            schema,
            constraints: Some(constraints),
            message: format!(
                "Failed to read the source for dataset '{dataset_name}' (cayenne): this instance is a read replica of '{recorded_address}' and does not read the source."
            ),
        }))
    }

    /// Creates a federated table without checking if the schema matches the existing acceleration checkpoint.
    pub fn new_unchecked(table_provider: Arc<dyn TableProvider>) -> Self {
        Self::Immediate(table_provider)
    }

    /// Creates a federated table, and first checks if the schema matches the existing acceleration checkpoint.
    ///
    /// `stored` says what the acceleration can do with a column this build reads as another
    /// type than the build that stored it ([`retyping`]), and carries the engine's own
    /// rewrites of a source type it stores differently: a checkpointed type that is the
    /// engine's rewrite of the source's is not a schema change.
    pub async fn new(
        dataset: Arc<DatasetSpec>,
        table_provider: Arc<dyn TableProvider>,
        source: Arc<dyn RefreshSource>,
        shutdown_token: CancellationToken,
        allow_schema_mismatch: bool,
        stored: StoredAcceleration,
    ) -> Self {
        let engine_type_rewrites = stored.engine_type_rewrites;
        let table_provider = table_provider_with_spicepod_metadata(
            table_provider,
            &dataset.metadata,
            &dataset.columns,
        );

        // When `allow_schema_mismatch` is `true`, schema differences are ignored and the
        // table provider is returned immediately. The caller is responsible for handling
        // schema evolution (e.g. `file_update` mode detects changes and recreates the acceleration).
        if allow_schema_mismatch {
            return Self::new_unchecked(table_provider);
        }

        let Some(checkpoint) = source.checkpointer().await else {
            // Either this is not an accelerated table or the checkpoint does not exist.
            return Self::new_unchecked(table_provider);
        };
        // A schema recorded for an acceleration no refresh loads is not a load to keep
        // serving: the source's schema is the one a refresh will load.
        if !checkpoint.exists().await {
            return Self::new_unchecked(table_provider);
        }
        let Ok(Some(accelerated_schema)) = checkpoint.get_schema().await else {
            // The checkpoint exists but the schema is not available.
            return Self::new_unchecked(table_provider);
        };

        let federated_schema = table_provider.schema();

        if let Some(retyping) = Self::own_retyping(
            &dataset,
            &table_provider,
            source.as_ref(),
            checkpoint.as_ref(),
            &accelerated_schema,
            stored,
        )
        .await
        {
            match retyping {
                OwnRetyping::Adopt(retypes) => {
                    tracing::info!(
                        dataset = %dataset.name,
                        "Dataset '{}' registers with the types this Spice version reads its source as ({}); its acceleration takes them at its next load",
                        dataset.name,
                        describe_retypes(&retypes),
                    );
                    return Self::new_unchecked(table_provider);
                }
                OwnRetyping::Pause { retypes, refused } => {
                    tracing::warn!(
                        dataset = %dataset.name,
                        "{}",
                        retyping::paused_warning(&dataset.name.to_string(), &retypes, refused)
                    );
                    let deferred = Self::new_deferred_reporting(
                        Arc::clone(&dataset),
                        source,
                        accelerated_schema,
                        shutdown_token,
                        engine_type_rewrites,
                        false,
                        None,
                    );
                    // Paused, it serves what it held, search indexes included.
                    let _ = deferred.index_side.set(table_provider);
                    return Self::Deferred(deferred);
                }
            }
        }

        if dataset.on_schema_change == OnSchemaChange::Block {
            // `on_schema_change: block` (default). `stored_schema_difference` is
            // nullability-insensitive, so a no-op (or a nullability-only change)
            // registers immediately and any other difference, a timestamp that
            // gained or lost its time zone included, defers on the checkpoint
            // schema, retrying the source.
            if stored_schema_difference(
                &accelerated_schema,
                &federated_schema,
                engine_type_rewrites,
            )
            .is_none()
            {
                return Self::new_unchecked(table_provider);
            }
            return Self::Deferred(Self::new_deferred_with_schema(
                Arc::clone(&dataset),
                source,
                accelerated_schema,
                shutdown_token,
                engine_type_rewrites,
            ));
        }

        // Non-`block` policies use the widening-aware classifier so nullability
        // relaxations (which `schema_difference` ignores) are detected and routed
        // through the policy consistently. `classify` returns `Identical` for a
        // true no-op, so this still registers immediately when nothing changed.
        Self::new_with_schema_change_policy(
            dataset,
            table_provider,
            source,
            shutdown_token,
            accelerated_schema,
            engine_type_rewrites,
        )
    }

    /// What the dataset does with the columns this build reads as another type than the
    /// build that stored its acceleration, when those are its only difference from the
    /// source ([`retyping::recognize`]). `None` when the schemas match, or differ in
    /// anything else.
    async fn own_retyping(
        dataset: &DatasetSpec,
        table_provider: &Arc<dyn TableProvider>,
        source: &dyn RefreshSource,
        checkpoint: &dyn runtime_acceleration::dataset_checkpoint::DatasetCheckpointer,
        accelerated_schema: &SchemaRef,
        stored: StoredAcceleration,
    ) -> Option<OwnRetyping> {
        let federated_schema = table_provider.schema();
        let constraint_columns =
            dataset_constraint_columns(dataset, table_provider.constraints(), &federated_schema);
        let differs = stored_schema_difference(
            accelerated_schema,
            &federated_schema,
            stored.engine_type_rewrites,
        )
        .is_some()
            || (dataset.on_schema_change != OnSchemaChange::Block
                && !matches!(
                    schema_evolution::classify(
                        accelerated_schema,
                        &federated_schema,
                        &EvolutionContext {
                            constraint_columns: &constraint_columns
                        }
                    ),
                    SchemaEvolution::Identical
                ));
        if !differs {
            return None;
        }
        retyping::recognize(
            dataset.on_schema_change,
            source,
            checkpoint,
            accelerated_schema,
            &federated_schema,
            &constraint_columns,
            stored,
        )
        .await
    }

    /// Applies the dataset's non-`block` `on_schema_change` policy to a detected
    /// difference between the acceleration checkpoint schema and the source schema.
    ///
    /// A widening change inside the policy's evolution set registers Immediately
    /// with the new source provider — a Deferred provider would report the OLD
    /// schema and hide the change from the registration path that applies the
    /// engine evolution. Everything else is block-equivalent (Deferred + loud
    /// warn), and `fail` additionally records the actionable message for the
    /// dataset's error status while keeping the deferred retry so a source
    /// revert self-heals.
    fn new_with_schema_change_policy(
        dataset: Arc<DatasetSpec>,
        table_provider: Arc<dyn TableProvider>,
        source: Arc<dyn RefreshSource>,
        shutdown_token: CancellationToken,
        accelerated_schema: SchemaRef,
        engine_type_rewrites: TypeRewriteRules,
    ) -> Self {
        let policy = dataset.on_schema_change;
        let federated_schema = table_provider.schema();
        let constraint_columns =
            dataset_constraint_columns(&dataset, table_provider.constraints(), &federated_schema);
        let ctx = EvolutionContext {
            constraint_columns: &constraint_columns,
        };
        let dataset_name = dataset.name.to_string();
        let acceleration = dataset.acceleration.as_ref();
        let refresh_mode = source.resolve_refresh_mode(acceleration.and_then(|a| a.refresh_mode));
        let engine = acceleration.map(|a| a.engine);

        match schema_evolution::classify(&accelerated_schema, &federated_schema, &ctx) {
            SchemaEvolution::Identical => Self::new_unchecked(table_provider),
            SchemaEvolution::Widening(plan) => {
                let kind = widening_plan_kind(&plan);
                let change = plan.describe();
                if !evolution_allowed(policy, &plan) {
                    if policy == OnSchemaChange::Fail {
                        return Self::deferred_schema_change_failure(
                            dataset,
                            source,
                            accelerated_schema,
                            shutdown_token,
                            engine_type_rewrites,
                            kind,
                            &change,
                        );
                    }
                    SCHEMA_EVOLUTION_DETECTED
                        .add(1, &schema_evolution_labels(&dataset_name, kind, "startup"));
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "blocked_by_policy"),
                    );
                    tracing::warn!(
                        dataset = %dataset.name,
                        "Schema change detected ({change}), but `on_schema_change: {policy}` only evolves added columns. Serving the existing acceleration and retrying the source; revert the change or set `on_schema_change: sync_all_columns` to evolve it",
                    );
                    return Self::Deferred(Self::new_deferred_with_schema(
                        Arc::clone(&dataset),
                        source,
                        accelerated_schema,
                        shutdown_token,
                        engine_type_rewrites,
                    ));
                }
                if refresh_mode == RefreshMode::Caching {
                    SCHEMA_EVOLUTION_DETECTED
                        .add(1, &schema_evolution_labels(&dataset_name, kind, "startup"));
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "caching_mode"),
                    );
                    tracing::warn!(
                        dataset = %dataset.name,
                        "Schema change detected ({change}), but `refresh_mode: caching` does not support in-place schema evolution. Serving the existing acceleration; delete the acceleration data to adopt the new schema",
                    );
                    return Self::Deferred(Self::new_deferred_with_schema(
                        Arc::clone(&dataset),
                        source,
                        accelerated_schema,
                        shutdown_token,
                        engine_type_rewrites,
                    ));
                }
                if !engine.is_some_and(engine_supports_in_place_evolution) {
                    SCHEMA_EVOLUTION_DETECTED
                        .add(1, &schema_evolution_labels(&dataset_name, kind, "startup"));
                    SCHEMA_EVOLUTION_FAILED.add(
                        1,
                        &schema_evolution_labels(&dataset_name, kind, "engine_unsupported"),
                    );
                    tracing::warn!(
                        dataset = %dataset.name,
                        "Schema change detected ({change}), but the '{engine}' acceleration engine does not support in-place schema evolution. Serving the existing acceleration and retrying the source until its schema matches",
                        engine = engine.map_or_default(|e| e.to_string()),
                    );
                    return Self::Deferred(Self::new_deferred_with_schema(
                        Arc::clone(&dataset),
                        source,
                        accelerated_schema,
                        shutdown_token,
                        engine_type_rewrites,
                    ));
                }
                // Detection + applied metrics for this path are emitted by
                // `handle_schema_difference`, which re-classifies with the same
                // classifier and applies the engine evolution at registration.
                tracing::info!(
                    dataset = %dataset.name,
                    "Widening schema change detected ({change}); registering with the new source schema for in-place evolution",
                );
                Self::new_unchecked(table_provider)
            }
            SchemaEvolution::Incompatible { reason } => {
                if policy == OnSchemaChange::Fail {
                    return Self::deferred_schema_change_failure(
                        dataset,
                        source,
                        accelerated_schema,
                        shutdown_token,
                        engine_type_rewrites,
                        "incompatible",
                        &reason,
                    );
                }
                SCHEMA_EVOLUTION_DETECTED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, "incompatible", "startup"),
                );
                SCHEMA_EVOLUTION_FAILED.add(
                    1,
                    &schema_evolution_labels(&dataset_name, "incompatible", "incompatible"),
                );
                tracing::warn!(
                    dataset = %dataset.name,
                    "Schema change detected that cannot be evolved under `on_schema_change: {policy}`: {reason}. Serving the existing acceleration and retrying the source; revert the source schema change to recover",
                );
                Self::Deferred(Self::new_deferred_with_schema(
                    Arc::clone(&dataset),
                    source,
                    accelerated_schema,
                    shutdown_token,
                    engine_type_rewrites,
                ))
            }
        }
    }

    /// `on_schema_change: fail`: defer with the checkpoint schema (so a source
    /// revert self-heals through the retry loop) and record the actionable
    /// message for the registration path to surface as the dataset status.
    fn deferred_schema_change_failure(
        dataset: Arc<DatasetSpec>,
        source: Arc<dyn RefreshSource>,
        accelerated_schema: SchemaRef,
        shutdown_token: CancellationToken,
        engine_type_rewrites: TypeRewriteRules,
        kind: &'static str,
        change: &str,
    ) -> Self {
        let dataset_name = dataset.name.to_string();
        SCHEMA_EVOLUTION_DETECTED.add(1, &schema_evolution_labels(&dataset_name, kind, "startup"));
        SCHEMA_EVOLUTION_FAILED.add(
            1,
            &schema_evolution_labels(&dataset_name, kind, "fail_policy"),
        );
        let message = format!(
            "A schema change was detected for {dataset_name} ({change}), and `on_schema_change: fail` is set. The existing acceleration continues to serve the previous schema. Revert the source schema change to recover, or set `on_schema_change` to `append_new_columns` or `sync_all_columns` to evolve the schema."
        );
        tracing::error!(dataset = %dataset.name, "{message}");
        let mut deferred = Self::new_deferred_with_schema(
            dataset,
            source,
            accelerated_schema,
            shutdown_token,
            engine_type_rewrites,
        );
        deferred.schema_change_failure = Some(message);
        Self::Deferred(deferred)
    }

    /// When `on_schema_change: fail` deferred the provider because of a detected
    /// source schema change, returns the actionable message so the registration
    /// path can surface it as the dataset's error status.
    #[must_use]
    pub fn schema_change_failure(&self) -> Option<&str> {
        match self {
            Self::Immediate(_) => None,
            Self::Deferred(deferred) => deferred.schema_change_failure.as_deref(),
        }
    }

    /// A table served from an existing acceleration — registered with its
    /// checkpoint's schema — while a background task keeps trying to connect to the
    /// source until its provider is available.
    ///
    /// `engine_type_rewrites` are as for [`Self::new`]: the source the task reaches
    /// serves the acceleration once its schema differs from the checkpoint's by no more
    /// than them. `stored` says what the acceleration could do with a column this build
    /// reads as another type, so that the warning for one names the right fix.
    #[must_use]
    pub fn new_deferred(
        dataset: Arc<DatasetSpec>,
        source: Arc<dyn RefreshSource>,
        checkpoint_schema: SchemaRef,
        shutdown_token: CancellationToken,
        engine_type_rewrites: TypeRewriteRules,
        stored: Option<StoredAcceleration>,
    ) -> Self {
        let mut deferred = Self::new_deferred_reporting(
            dataset,
            source,
            checkpoint_schema,
            shutdown_token,
            engine_type_rewrites,
            true,
            stored,
        );
        deferred.awaits_source = true;
        Self::Deferred(deferred)
    }

    /// Waits until the source has been reached: at once for an immediate table; for a
    /// deferred one, the first time its background task reads the source, whether or
    /// not the schema it reports matches the acceleration's (the dataset then serves
    /// the acceleration's schema). Returns `false` when the task ends without reaching
    /// the source, such as at shutdown.
    pub async fn wait_for_source_reached(&self) -> bool {
        match self {
            Self::Immediate(_) => true,
            Self::Deferred(deferred) => {
                let mut source_reached = deferred.source_reached.clone();
                source_reached.wait_for(|reached| *reached).await.is_ok()
            }
        }
    }

    /// Whether this table is waiting for its source to be reached for the first time.
    /// A table deferred because the source it reached has a different schema has
    /// reached its source, so it does not await it.
    #[must_use]
    pub fn awaits_source(&self) -> bool {
        matches!(self, Self::Deferred(deferred) if deferred.awaits_source)
    }

    /// Whether this table is deferred because the source it reached has a schema the
    /// dataset's `on_schema_change` policy holds back, so the existing acceleration keeps
    /// being served on the schema it was built with until that change is resolved.
    #[must_use]
    pub fn holds_schema_change(&self) -> bool {
        matches!(self, Self::Deferred(deferred) if !deferred.awaits_source)
    }

    /// The source's constraints. While the source is unreachable (a deferred
    /// provider), these are the primary key the acceleration was built with, as its
    /// checkpoint records it, so the acceleration registers with the key its
    /// existing table has.
    #[must_use]
    pub fn constraints(&self) -> Option<&Constraints> {
        match self {
            Self::Immediate(table_provider) => table_provider.constraints(),
            Self::Deferred(deferred_table_provider) => deferred_table_provider.constraints.as_ref(),
        }
    }

    /// Attempts to return the [`TableProvider`] without waiting for a deferred [`TableProvider`] that has not resolved yet.
    ///
    /// Returns `None` until the [`DeferredTableProvider`] has resolved.
    pub fn try_table_provider_sync(&self) -> Option<Arc<dyn TableProvider>> {
        Some(Arc::clone(self.try_table_provider_sync_ref()?))
    }

    /// The provider whose layers carry the source-side search indexes: the resolved
    /// provider, or, for a dataset serving its acceleration with refreshes paused, the
    /// source's provider its indexes are kept with. Index discovery only: reads and
    /// refreshes go through [`Self::try_table_provider_sync_ref`], which stays `None`
    /// for a paused dataset.
    #[must_use]
    pub fn index_provider_sync_ref(&self) -> Option<&Arc<dyn TableProvider>> {
        match self {
            Self::Immediate(table_provider) => Some(table_provider),
            Self::Deferred(deferred) => deferred.table.get().or_else(|| deferred.index_side.get()),
        }
    }

    /// Attempts to return the [`TableProvider`] without waiting for a deferred [`TableProvider`] that has not resolved yet.
    ///
    /// Returns `None` until the [`DeferredTableProvider`] has resolved.
    pub fn try_table_provider_sync_ref(&self) -> Option<&Arc<dyn TableProvider>> {
        let deferred_table_provider = match self {
            Self::Immediate(table_provider) => return Some(table_provider),
            Self::Deferred(deferred_table_provider) => deferred_table_provider,
        };

        deferred_table_provider.table.get()
    }

    pub async fn table_provider(&self) -> Arc<dyn TableProvider> {
        match self.try_wait_table_provider().await {
            Ok(table_provider) | Err((FederatedResolutionError::Unavailable, table_provider)) => {
                table_provider
            }
        }
    }

    /// The provider an `on_zero_results: use_source` fallback scans.
    ///
    /// [`Self::table_provider`] waits for a deferred provider for as long as its source
    /// stays unreachable, so a fallback through it would hang the query until the
    /// source came back. This instead asks the background task to try the source now
    /// and waits for that attempt only, at most [`FALLBACK_SOURCE_WAIT`]: when the
    /// source answers the fallback scans it, and otherwise the returned provider fails
    /// the scan with why the source could not be reached. A fallback right after a
    /// failed attempt fails at once with that attempt's cause.
    pub async fn fallback_table_provider(&self) -> Arc<dyn TableProvider> {
        self.fallback_table_provider_within(FALLBACK_SOURCE_WAIT)
            .await
    }

    async fn fallback_table_provider_within(&self, wait: Duration) -> Arc<dyn TableProvider> {
        let deferred = match self {
            Self::Immediate(table_provider) => return Arc::clone(table_provider),
            Self::Deferred(deferred) => deferred,
        };
        if let Some(Ok(table_provider) | Err((_, table_provider))) = deferred.resolved() {
            return table_provider;
        }

        let mut failed_attempts = deferred.failed_attempts.clone();
        let seen = failed_attempts.borrow_and_update().clone();
        if let Some((failed_at, cause)) = &seen.last
            && failed_at.elapsed() < FALLBACK_RECENT_FAILURE
        {
            return deferred.fallback_source_unavailable(cause);
        }

        deferred.retry_now.notify_one();
        let next_failure = async {
            let cause = failed_attempts
                .wait_for(|attempts| attempts.count > seen.count)
                .await
                .ok()
                .and_then(|attempts| attempts.last.as_ref().map(|(_, cause)| cause.clone()));
            match cause {
                Some(cause) => cause,
                // The task ended: it sent a provider or was cancelled, and the
                // resolution below answers either way.
                None => std::future::pending().await,
            }
        };
        let outcome = tokio::time::timeout(wait, async {
            tokio::select! {
                biased;
                resolution = self.try_wait_table_provider() => Ok(resolution),
                cause = next_failure => Err(cause),
            }
        })
        .await;
        match outcome {
            Ok(Ok(Ok(table_provider) | Err((_, table_provider)))) => table_provider,
            Ok(Err(cause)) => deferred.fallback_source_unavailable(&cause),
            Err(_) => deferred.fallback_source_unavailable(&format!(
                "the source did not answer within {}s",
                wait.as_secs()
            )),
        }
    }

    /// Resolves the federated [`TableProvider`], distinguishing successful
    /// resolution from the fallback case where the deferred task did not
    /// produce a real provider.
    ///
    /// For [`FederatedTable::Immediate`] this always returns `Ok`. For
    /// [`FederatedTable::Deferred`] it awaits the deferred task and returns
    /// `Ok` only if a real [`TableProvider`] was produced; otherwise it
    /// returns `Err((FederatedResolutionError::Unavailable, provider))`,
    /// where `provider` is the fallback that errors on scan. The fallback
    /// provider is still returned in the `Err` variant so callers that just
    /// want a provider (e.g. query scan paths) can fall through to it.
    /// # Errors
    ///
    /// Returns [`FederatedResolutionError::Unavailable`] with the fallback provider
    /// when the deferred task finished without producing a real provider — cancelled
    /// during shutdown, or the task panicked.
    pub async fn try_wait_table_provider(&self) -> ProviderResolution {
        let deferred_table_provider = match self {
            Self::Immediate(table_provider) => return Ok(Arc::clone(table_provider)),
            Self::Deferred(deferred_table_provider) => deferred_table_provider,
        };

        // If the table provider is available now, return it (respecting any prior fallback).
        if let Some(resolved) = deferred_table_provider.resolved() {
            return resolved;
        }

        // Not resolved yet: wait on the deferred task. Several callers can get here at
        // once (the refresh and `ready_state: on_schema_resolved`'s readiness wait, for
        // one), so whoever takes the lock second must re-check what the first resolved.
        let mut pending = deferred_table_provider.receiver.lock().await;
        if let Some(resolved) = deferred_table_provider.resolved() {
            return resolved;
        }

        // Whoever receives sets the table before releasing the lock, so the receiver
        // has not completed here. Await it in place rather than moving it out, so a
        // caller dropped mid-wait (shutdown, or a cancelled query) leaves it for the
        // next one.
        let received = if pending.is_terminated() {
            None
        } else {
            (&mut *pending).await.ok()
        };

        if let Some(table_provider) = received {
            let _ = deferred_table_provider
                .table
                .set(Arc::clone(&table_provider));
            Ok(table_provider)
        } else {
            // The deferred task was cancelled (e.g. during shutdown) or panicked
            // without sending a provider. Return a provider that errors on scan
            // so queries fail explicitly instead of silently returning zero rows.
            let unavailable: Arc<dyn TableProvider> = Arc::new(UnavailableTableProvider::new(
                deferred_table_provider.schema(),
                &deferred_table_provider.dataset_name,
            ));
            let _ = deferred_table_provider.table.set(Arc::clone(&unavailable));
            deferred_table_provider
                .resolved_unavailable
                .store(true, Ordering::Release);
            Err((FederatedResolutionError::Unavailable, unavailable))
        }
    }

    pub fn schema(&self) -> SchemaRef {
        match self {
            Self::Immediate(table_provider) => table_provider.schema(),
            Self::Deferred(deferred_table_provider) => Arc::clone(&deferred_table_provider.schema),
        }
    }

    /// A provider that serves `schema` — the acceleration checkpoint's — until the
    /// source resolves. The primary key the checkpoint records becomes the
    /// provider's constraints and is removed from the schema it registers with.
    fn new_deferred_with_schema(
        dataset: Arc<DatasetSpec>,
        source: Arc<dyn RefreshSource>,
        schema: SchemaRef,
        shutdown_token: CancellationToken,
        engine_type_rewrites: TypeRewriteRules,
    ) -> DeferredTableProvider {
        Self::new_deferred_reporting(
            dataset,
            source,
            schema,
            shutdown_token,
            engine_type_rewrites,
            true,
            None,
        )
    }

    /// [`Self::new_deferred_with_schema`], which warns once when the source it reaches has
    /// another schema only if `report_mismatch`: a caller that already said why the
    /// dataset serves its acceleration passes `false`. When the difference is only columns
    /// this build reads as another type, `stored` decides whether the warning says the
    /// dataset pauses or that a restart loads the new types; without it, a restart.
    fn new_deferred_reporting(
        dataset: Arc<DatasetSpec>,
        source: Arc<dyn RefreshSource>,
        schema: SchemaRef,
        shutdown_token: CancellationToken,
        engine_type_rewrites: TypeRewriteRules,
        report_mismatch: bool,
        stored: Option<StoredAcceleration>,
    ) -> DeferredTableProvider {
        let constraints =
            crate::accelerated::checkpoint_primary_key::acceleration_primary_key(&schema);
        let schema =
            crate::accelerated::checkpoint_primary_key::without_acceleration_primary_key(schema);
        let dataset_name = dataset.name.clone();
        let dataset_name_str = dataset_name.to_string();
        let accelerated_schema = Arc::clone(&schema);

        let (tx, rx) = oneshot::channel();
        let (source_reached_tx, source_reached) = watch::channel(false);
        let (failed_attempts_tx, failed_attempts) = watch::channel(FailedAttempts::default());
        let retry_now = Arc::new(Notify::new());
        let task_retry_now = Arc::clone(&retry_now);
        tokio::spawn(async move {
            let mut backoff = FibonacciBackoffBuilder::new().max_retries(None).build();
            let tracer = OnceTracer::new();
            let source = Arc::clone(&source);
            let attempt = || async {
                match source.read_provider().await {
                    Ok(table_provider) => {
                        source_reached_tx.send_replace(true);
                        let federated_schema = table_provider.schema();

                        if let Some(differences) = stored_schema_difference(
                            &accelerated_schema,
                            &federated_schema,
                            engine_type_rewrites,
                        ) {
                            let error = DataConnectorError::SchemaMismatch {
                                dataset_name: dataset_name.to_string(),
                                differences,
                            };
                            if !report_mismatch {
                                tracing::debug!("{error}");
                            } else if let Some(retypes) = retyping::retyped_since_start(
                                source.as_ref(),
                                &accelerated_schema,
                                &federated_schema,
                                engine_type_rewrites,
                            )
                            .await
                            {
                                // Registered with the stored types before the source
                                // answered: a refresh would cast the new types to them,
                                // so the dataset keeps serving them. A start that reaches
                                // the source loads the new types, unless the acceleration
                                // cannot take them at all.
                                let name = dataset_name.to_string();
                                let decision = stored.map(|stored| {
                                    let constraint_columns = dataset_constraint_columns(
                                        &dataset,
                                        table_provider.constraints(),
                                        &federated_schema,
                                    );
                                    retyping::decide(retypes.clone(), &constraint_columns, stored)
                                });
                                if let Some(OwnRetyping::Pause { retypes, refused }) = decision {
                                    // Its search indexes stay unattached: they were not
                                    // filled from the acceleration when it started, so a
                                    // search would answer from an empty index. A search
                                    // reports the dataset has none until a restart, which
                                    // fills them as it registers the dataset paused.
                                    warn_once!(
                                        tracer,
                                        "{}",
                                        retyping::paused_warning(&name, &retypes, refused)
                                    );
                                } else {
                                    warn_once!(
                                        tracer,
                                        "{}",
                                        retyping::restart_warning(&name, &retypes)
                                    );
                                }
                            } else {
                                warn_once!(tracer, "{}", error);
                            }
                            return Err(error.to_string());
                        }

                        Ok(table_provider)
                    }
                    Err(e) => Err(e.to_string()),
                }
            };
            // Retries with a Fibonacci backoff, and at once when a fallback query asks
            // for the source through `retry_now`.
            let retry_fut = async {
                loop {
                    match attempt().await {
                        Ok(table_provider) => return table_provider,
                        Err(cause) => {
                            failed_attempts_tx.send_modify(|attempts| {
                                attempts.count += 1;
                                attempts.last =
                                    Some((Instant::now(), util::single_line(&cause).into_owned()));
                            });
                            let delay = backoff.next_backoff().unwrap_or(Duration::from_secs(300));
                            tokio::select! {
                                () = tokio::time::sleep(delay) => {}
                                () = task_retry_now.notified() => {}
                            }
                        }
                    }
                }
            };

            // Use tokio::select! so that the retry loop is interrupted immediately
            // when the runtime begins shutting down (e.g. on Ctrl-C).
            let table_provider = tokio::select! {
                table_provider = retry_fut => table_provider,
                () = shutdown_token.cancelled() => {
                    tracing::debug!("Deferred table provider for '{}' cancelled due to shutdown.", dataset.name);
                    return;
                }
            };

            let table_provider = table_provider_with_spicepod_metadata(
                table_provider,
                &dataset.metadata,
                &dataset.columns,
            );
            if tx.send(table_provider).is_err() {
                tracing::error!(
                    "Failed to send deferred table provider for dataset '{}': Channel closed.",
                    dataset.name,
                );
            }
            tracing::info!("Connection to source re-established for {dataset_name}.");
        });

        DeferredTableProvider {
            receiver: Mutex::new(rx),
            schema,
            table: OnceLock::new(),
            resolved_unavailable: AtomicBool::new(false),
            dataset_name: dataset_name_str,
            constraints,
            schema_change_failure: None,
            awaits_source: false,
            source_reached,
            failed_attempts,
            retry_now,
            index_side: Arc::new(OnceLock::new()),
        }
    }
}

#[async_trait]
impl FederatedTableProvider for FederatedTable {
    async fn table_provider(&self) -> Arc<dyn TableProvider> {
        FederatedTable::table_provider(self).await
    }

    fn try_table_provider_sync(&self) -> Option<Arc<dyn TableProvider>> {
        FederatedTable::try_table_provider_sync(self)
    }
}

/// The columns `retypes` names, each with its stored type and the type it is read as.
fn describe_retypes(retypes: &[arrow_tools::type_mapping::OwnRetype]) -> String {
    retypes
        .iter()
        .map(|retype| {
            format!(
                "column '{}' as {}, stored as {}",
                retype.column, retype.source, retype.stored
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, OnceLock, atomic::AtomicBool};
    use std::time::{Duration, Instant};

    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::datasource::{TableProvider, empty::EmptyTable};
    use datafusion::prelude::SessionContext;
    use tokio::sync::{Mutex, Notify, oneshot, watch};

    use super::{DeferredTableProvider, FailedAttempts, FederatedTable};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
    }

    /// A deferred table whose resolution the test controls through the returned sender.
    fn deferred() -> (FederatedTable, oneshot::Sender<Arc<dyn TableProvider>>) {
        let (table, tx, _attempts) = deferred_with_attempts();
        (table, tx)
    }

    /// The background task's side of a deferred table: the sender of its failed
    /// attempts, and the notification a fallback wakes it with.
    struct Task {
        failed_attempts: watch::Sender<FailedAttempts>,
        retry_now: Arc<Notify>,
    }

    impl Task {
        fn fail(&self, cause: &str) {
            self.failed_attempts.send_modify(|attempts| {
                attempts.count += 1;
                attempts.last = Some((Instant::now(), cause.to_string()));
            });
        }
    }

    /// [`deferred`] whose failed attempts the test also controls.
    fn deferred_with_attempts() -> (
        FederatedTable,
        oneshot::Sender<Arc<dyn TableProvider>>,
        Task,
    ) {
        let (tx, rx) = oneshot::channel();
        let (failed_attempts_tx, failed_attempts) = watch::channel(FailedAttempts::default());
        let retry_now = Arc::new(Notify::new());
        let task = Task {
            failed_attempts: failed_attempts_tx,
            retry_now: Arc::clone(&retry_now),
        };
        let table = FederatedTable::Deferred(DeferredTableProvider {
            receiver: Mutex::new(rx),
            table: OnceLock::new(),
            resolved_unavailable: AtomicBool::new(false),
            schema: schema(),
            dataset_name: "deferred_ds".to_string(),
            constraints: None,
            schema_change_failure: None,
            awaits_source: false,
            source_reached: watch::channel(false).1,
            failed_attempts,
            retry_now,
            index_side: Arc::new(OnceLock::new()),
        });
        (table, tx, task)
    }

    /// The error a scan of `provider` returns, or `None` when the scan plans.
    async fn scan_error(provider: &Arc<dyn TableProvider>) -> Option<String> {
        let ctx = SessionContext::new();
        provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .err()
            .map(|error| error.to_string())
    }

    fn provider() -> Arc<dyn TableProvider> {
        Arc::new(EmptyTable::new(schema()))
    }

    /// The refresh and `ready_state: on_schema_resolved`'s readiness wait both wait on
    /// the same deferred table; the one that takes the lock second must get the
    /// provider the first one received.
    #[tokio::test]
    async fn concurrent_waiters_both_resolve() {
        let (table, tx) = deferred();
        let table = Arc::new(table);

        let first = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.try_wait_table_provider().await.is_ok() }
        });
        let second = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.try_wait_table_provider().await.is_ok() }
        });
        // Let both waiters pass the lock-free check before the provider arrives.
        tokio::task::yield_now().await;
        tx.send(provider()).expect("the receiver is still waiting");

        assert!(first.await.expect("first waiter must not panic"));
        assert!(second.await.expect("second waiter must not panic"));
    }

    /// A waiter dropped mid-wait (shutdown, a cancelled query) must leave the pending
    /// resolution for the next waiter rather than taking it with it.
    #[tokio::test]
    async fn a_cancelled_waiter_leaves_the_resolution_for_the_next() {
        let (table, tx) = deferred();

        let cancelled =
            tokio::time::timeout(Duration::from_millis(10), table.try_wait_table_provider()).await;
        assert!(cancelled.is_err(), "nothing has been sent yet");

        tx.send(provider()).expect("the receiver is still waiting");
        assert!(
            table.try_wait_table_provider().await.is_ok(),
            "the provider sent after the cancelled wait must still resolve"
        );
    }

    /// While the source has not been reached, a fallback asks the background task to
    /// try it now and fails with that attempt's cause, instead of waiting for the
    /// source to come back.
    #[tokio::test]
    async fn a_fallback_fails_with_the_cause_of_the_attempt_it_asks_for() {
        let (table, _tx, task) = deferred_with_attempts();
        let table = Arc::new(table);

        let fallback = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.fallback_table_provider().await }
        });
        tokio::time::timeout(Duration::from_secs(5), task.retry_now.notified())
            .await
            .expect("the fallback must wake the background task");
        task.fail("Cannot connect to the dataset deferred_ds (postgres) on db:5432.");

        let provider = tokio::time::timeout(Duration::from_secs(5), fallback)
            .await
            .expect("the fallback must answer once the attempt fails")
            .expect("the fallback must not panic");
        let error = scan_error(&provider)
            .await
            .expect("scanning an unreachable source must fail");
        assert!(
            error.contains("on_zero_results: use_source")
                && error
                    .contains("Cannot connect to the dataset deferred_ds (postgres) on db:5432."),
            "the error must say the fallback could not reach the source and why: {error}"
        );
    }

    /// A fallback right after a failed attempt answers with that attempt's cause
    /// without asking for another.
    #[tokio::test]
    async fn a_fallback_right_after_a_failed_attempt_fails_at_once() {
        let (table, _tx, task) = deferred_with_attempts();
        task.fail("connection refused");

        let provider =
            tokio::time::timeout(Duration::from_millis(500), table.fallback_table_provider())
                .await
                .expect("a recent failure must answer without waiting");
        let error = scan_error(&provider).await.expect("the scan must fail");
        assert!(error.contains("connection refused"), "{error}");
        assert!(
            tokio::time::timeout(Duration::from_millis(50), task.retry_now.notified())
                .await
                .is_err(),
            "a recent failure must not ask for another attempt"
        );
    }

    /// A fallback whose attempt reaches the source scans the provider it produced.
    #[tokio::test]
    async fn a_fallback_scans_the_source_once_its_attempt_reaches_it() {
        let (table, tx, task) = deferred_with_attempts();
        let table = Arc::new(table);

        let fallback = tokio::spawn({
            let table = Arc::clone(&table);
            async move { table.fallback_table_provider().await }
        });
        tokio::time::timeout(Duration::from_secs(5), task.retry_now.notified())
            .await
            .expect("the fallback must wake the background task");
        tx.send(provider()).expect("the receiver is still waiting");

        let provider = tokio::time::timeout(Duration::from_secs(5), fallback)
            .await
            .expect("the fallback must answer once the source is reached")
            .expect("the fallback must not panic");
        assert_eq!(
            scan_error(&provider).await,
            None,
            "the source's provider must scan"
        );
        assert!(
            table.try_table_provider_sync().is_some(),
            "the provider the fallback received is kept for later queries"
        );
    }

    /// An attempt that neither fails nor succeeds in time does not hold the query
    /// past the wait.
    #[tokio::test]
    async fn a_fallback_gives_up_after_its_wait() {
        let (table, _tx, _task) = deferred_with_attempts();

        let provider = tokio::time::timeout(
            Duration::from_secs(5),
            table.fallback_table_provider_within(Duration::from_millis(50)),
        )
        .await
        .expect("the fallback must give up after its wait");
        let error = scan_error(&provider).await.expect("the scan must fail");
        assert!(error.contains("did not answer within"), "{error}");
    }

    /// An immediate table is scanned as is.
    #[tokio::test]
    async fn an_immediate_table_falls_back_to_its_provider() {
        let table = FederatedTable::new_unchecked(provider());
        assert_eq!(
            scan_error(&table.fallback_table_provider().await).await,
            None
        );
    }
}
