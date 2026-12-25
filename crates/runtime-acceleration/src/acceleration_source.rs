/*
Copyright 2026 The Spice.ai OSS Authors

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

use crate::acceleration::{Acceleration, is_sink_connector};
use crate::schema_change::OnSchemaChange;
use datafusion::common::TableReference;
use runtime_secrets::Secrets;
use std::{future::Future, pin::Pin, sync::Arc};
use tokio::sync::RwLock;

pub type InitializedSourcesFuture<'a> =
    Pin<Box<dyn Future<Output = Vec<Arc<dyn AccelerationSource>>> + Send + 'a>>;

/// Which source an acceleration's rows come from. An engine that keeps the
/// acceleration as a copy in a shared state location records it with the copy,
/// and never serves an instance a copy of another source.
///
/// Settings that shape the rows of one source (`refresh_sql`, refresh frequency,
/// retention, credentials, tuning) are not part of it: they apply to the stored
/// acceleration in place, as on a single instance.
#[derive(Clone, Debug, Default)]
pub struct SourceDefinition {
    /// A dataset's `from`; empty for a view, whose source is what it reads.
    pub from: String,
    /// The connection settings that say which source the connector reads: those
    /// its connector names (`DataConnectorFactory::source_identity`), or every
    /// setting the Spicepod sets for a connector that names none.
    pub connection: Vec<ConnectionSetting>,
    /// For a view, the source of each dataset or view its SQL reads, by name.
    pub reads: Vec<(String, SourceDefinition)>,
}

/// One connection setting of a source, as its connector reads it.
#[derive(Clone, Debug)]
pub struct ConnectionSetting {
    /// The name the Spicepod gives the setting (`pg_host`).
    pub name: String,
    pub value: secrecy::SecretString,
    /// Whether the connector declares the setting secret. A secret is recorded
    /// only together with the other settings, never on its own.
    pub secret: bool,
}

/// What [`AccelerationSource::definition`] returns.
pub type DefinitionFuture<'a> = Pin<
    Box<
        dyn Future<
                Output = Result<Option<SourceDefinition>, Box<dyn std::error::Error + Send + Sync>>,
            > + Send
            + 'a,
    >,
>;

/// Represents an acceleration source component, such as a dataset or a view.
/// Provides additional information about the source, such as its name and associated metadata.
pub trait AccelerationSource: Send + Sync {
    /// Returns a clone of the source as an `Arc<dyn AccelerationSource>`
    fn clone_arc(&self) -> Arc<dyn AccelerationSource>;

    /// Returns true if the source uses file-based acceleration
    fn is_file_accelerated(&self) -> bool;

    /// Returns the application associated with this source
    fn app(&self) -> Arc<app::App>;

    /// The runtime's check of its configured shared state location.
    fn state_location_check(&self) -> Option<&Arc<runtime_state_location::StateLocationCheck>>;

    /// Returns the secrets store associated with this source
    fn secrets(&self) -> Arc<RwLock<Secrets>>;

    /// The runtime's shared snapshot notification consumers, when this source
    /// can load snapshot accelerations locally. Bootstrap and refresh must use
    /// the same registry so datasets never compete for messages on one queue.
    fn snapshot_notifications(
        &self,
    ) -> Option<Arc<crate::snapshot::notifications::SnapshotNotifications>>;

    /// Returns the acceleration configuration if it exists
    fn acceleration(&self) -> Option<&Acceleration>;

    /// Returns the name of this source
    fn name(&self) -> &TableReference;

    /// The name of the connector this source's rows arrive from — the `from:`
    /// prefix (`debezium`, `cdc`, `sink`, `postgres`, …) — or `None` for a source
    /// with no connector.
    ///
    /// Load-bearing because `DataConnector::resolve_refresh_mode` fills in an unset
    /// `refresh_mode` and its result is never written back into [`Acceleration`]:
    /// `acceleration().refresh_mode` is still `None` for a genuine `debezium:`/`cdc:`
    /// stream. A consumer that must know the mode the source will actually run with
    /// maps this name through the connector-default table instead of reading the
    /// field raw (see [`crate::acceleration::unset_refresh_mode_for_connector`]).
    ///
    /// Deliberately has NO default implementation: every impl states its own answer,
    /// so a new source cannot silently inherit a wrong `None` and misclassify itself.
    fn connector_name(&self) -> Option<&str>;

    /// The `on_schema_change` policy this source declares, or `None` for a source that
    /// has no such policy — a view, or a table created by DDL.
    ///
    /// An engine that can widen its stored schema in place asks here instead of
    /// downcasting to the source's concrete type: `None` is the answer that keeps schema
    /// evolution off, which is what a source with no policy to state must resolve to.
    ///
    /// Deliberately has NO default implementation, for the same reason as
    /// [`Self::connector_name`]: a default would let a new source silently inherit
    /// somebody else's schema-change policy.
    fn on_schema_change(&self) -> Option<OnSchemaChange>;

    /// The settings in this source's Spicepod that define the rows its acceleration
    /// stores, or `None` for a source no Spicepod defines (a table created by DDL, an
    /// internal table).
    ///
    /// Deliberately has NO default implementation: a source that silently answered
    /// `None` would let an engine serve it another definition's copy.
    fn definition(&self) -> DefinitionFuture<'_>;

    /// Whether rows can reach this source through anything other than its refresh path
    /// — `access: read_write` on a dataset, or DML against a DDL-created table.
    ///
    /// Load-bearing for scan freshness: only a source that provably takes no writes of
    /// its own can serve a scan from a slightly older view of its accelerator, because
    /// for anything else a pre-mutation view is a stale (wrong) result. A source that
    /// cannot prove it is write-free answers `true`.
    ///
    /// Deliberately has NO default implementation: the safe answer here is the
    /// permissive one, and a default would hand a new source the *restrictive* answer
    /// and with it a silently stale read.
    fn allows_write(&self) -> bool;

    /// Returns the time column name if configured, None otherwise.
    /// Views always return None as they don't support time-based append mode.
    fn time_column(&self) -> Option<&str>;

    /// The divisor that turns nanoseconds into the unit of an integer
    /// `time_column` (`1_000_000_000` for seconds, `1_000_000` for milliseconds,
    /// `1` for nanoseconds). `None` when the column is not a unix-epoch integer.
    fn unix_timestamp_scale(&self) -> Option<u128>;

    /// The column whose full-text index an accelerator that keeps one beside
    /// its data (Cayenne in the object-native location) should maintain, or
    /// `None` when this source asks for no such index: no full-text column,
    /// several, or an external search engine named for it. The runtime builds
    /// no other index for a source that answers `Some` and is served that way,
    /// so the answer must come from the same spec the runtime decides from
    /// (`runtime_component::column::native_full_text_column`).
    ///
    /// Deliberately has NO default implementation: a source that silently
    /// answered `None` would leave its full-text column with no index at all.
    fn native_full_text_column(&self) -> Option<&str>;

    /// The divisor that turns nanoseconds into the unit of a numeric
    /// `time_column` (`1_000_000_000` for seconds, `1_000_000` for milliseconds,
    /// `1` for nanoseconds). `None` when the column does not hold unix-epoch numbers.
    ///
    /// Deliberately has NO default implementation: a source that silently
    /// answered `None` would have time-based retention refuse its epoch column.
    fn unix_timestamp_scale(&self) -> Option<u128>;

    /// Returns a reference to `Any` for downcasting
    fn as_any(&self) -> &dyn std::any::Any;

    /// Returns all initialized acceleration sources (datasets and views) known to this source's
    /// runtime. Used by `DuckDB` to attach peer file-mode databases. Default returns empty.
    fn initialized_sources(&self) -> InitializedSourcesFuture<'_> {
        Box::pin(async { vec![] })
    }

    /// Opens this source's acceleration checkpoint, read-only, for the snapshot
    /// bootstrap to compare a downloaded snapshot against.
    ///
    /// Returns a factory rather than the checkpointer itself because opening one
    /// touches the accelerator, which the caller may decide not to do.
    ///
    /// The source resolves the accelerator itself instead of taking a registry
    /// parameter, and that is load-bearing rather than stylistic: the registry type
    /// lives in `data-accelerator-api`, which sits **above** this crate, so a
    /// signature naming it would not compile. Keeping the resolution on the impl
    /// side is what lets the snapshot bootstrap live below `runtime`.
    ///
    /// Deliberately has NO default implementation, for the same reason as
    /// [`Self::connector_name`]: a default returning a no-op checkpointer would
    /// silently disable snapshot-vs-checkpoint reconciliation for any new source.
    fn checkpointer_factory(
        &self,
        snapshot_behavior: crate::snapshot::SnapshotBehavior,
    ) -> crate::dataset_checkpoint::DatasetCheckpointerFactory;
}

/// Whether `source`'s existing acceleration is rebuilt from the source when its stored
/// table was built with settings it cannot adopt in place, rather than kept with the
/// settings it was built with.
///
/// [`Acceleration::rebuilds_on_settings_change`] for the mode `source` actually runs
/// with, except for a `sink` or `otlp` dataset ([`is_sink_connector`]): its rows arrive
/// only by writes to the acceleration, so whatever its refresh mode, nothing reloads them.
#[must_use]
pub fn rebuilds_on_settings_change(source: &dyn AccelerationSource) -> bool {
    source
        .acceleration()
        .is_some_and(|acceleration| rebuilds_for_connector(acceleration, source.connector_name()))
}

/// [`rebuilds_on_settings_change`] for `acceleration` read from the connector named
/// `connector_name`.
fn rebuilds_for_connector(acceleration: &Acceleration, connector_name: Option<&str>) -> bool {
    !connector_name.is_some_and(is_sink_connector)
        && acceleration
            .rebuilds_on_settings_change(refresh_mode_for_connector(acceleration, connector_name))
}

/// The refresh mode `source` actually runs with, applying the connector's fill-in for an
/// unset `refresh_mode`.
///
/// `DataConnector::resolve_refresh_mode` decides that fill-in and its result is never
/// written back into the [`Acceleration`], so `acceleration.refresh_mode` is still `None`
/// for a genuine `debezium:`/`cdc:` stream or a `sink:` dataset. Mapping the source's
/// connector name through [`crate::acceleration::unset_refresh_mode_for_connector`] — the
/// same table the runtime builder classifies the pod with — recovers it.
///
/// A source with no connector (a view, an Iceberg DDL table) has no default to apply and
/// falls back to `full`, which is what those paths resolve an unset mode to.
#[must_use]
pub fn resolved_refresh_mode(
    source: &dyn AccelerationSource,
    acceleration: &Acceleration,
) -> crate::acceleration::RefreshMode {
    refresh_mode_for_connector(acceleration, source.connector_name())
}

/// [`resolved_refresh_mode`] for `acceleration` read from the connector named
/// `connector_name`.
fn refresh_mode_for_connector(
    acceleration: &Acceleration,
    connector_name: Option<&str>,
) -> crate::acceleration::RefreshMode {
    acceleration.refresh_mode.unwrap_or_else(|| {
        connector_name.map_or(
            crate::acceleration::RefreshMode::Full,
            crate::acceleration::unset_refresh_mode_for_connector,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::{Acceleration, rebuilds_for_connector};
    use crate::acceleration::{Mode, RefreshMode};

    fn file_acceleration(refresh_mode: Option<RefreshMode>) -> Acceleration {
        Acceleration {
            mode: Mode::File,
            refresh_mode,
            ..Acceleration::default()
        }
    }

    /// A `sink:` dataset holds only rows written to its acceleration, so even an explicit
    /// `refresh_mode: full` must never rebuild it; the same acceleration over a source is.
    #[test]
    fn a_sink_is_never_rebuilt_for_changed_settings() {
        let full = file_acceleration(Some(RefreshMode::Full));
        assert!(rebuilds_for_connector(&full, Some("postgres")));
        assert!(rebuilds_for_connector(&full, None));
        assert!(!rebuilds_for_connector(&full, Some("sink")));
        assert!(!rebuilds_for_connector(&full, Some("otlp")));
    }

    /// An unset refresh mode is the connector's: `full` for most, `changes` for a CDC
    /// stream, which resumes from a recorded position and so must not be rebuilt.
    #[test]
    fn an_unset_refresh_mode_is_judged_as_the_connector_resolves_it() {
        let unset = file_acceleration(None);
        assert!(rebuilds_for_connector(&unset, Some("postgres")));
        assert!(rebuilds_for_connector(&unset, None));
        assert!(!rebuilds_for_connector(&unset, Some("debezium")));
        assert!(!rebuilds_for_connector(&unset, Some("cdc")));
        assert!(!rebuilds_for_connector(&unset, Some("sink")));
        assert!(!rebuilds_for_connector(&unset, Some("otlp")));
    }
}
