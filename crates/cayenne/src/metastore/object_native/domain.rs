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

//! Domain lifecycle, replay, and state operations.

use super::{
    super::{
        actions,
        state_reader::{self, DatasetStateReader},
    },
    Access, Domain, Head, Inner, NativeCatalogConfig, OpenSummary, Stop, ValueChange,
    fenced_message, invalid, not_writer_message, refused_change_message, replica_change_message,
    slot::{StateLease, StateSlot},
    subject,
    unit::{Handoff, OpenAs, Units},
};
use crate::{
    catalog::{CatalogError, CatalogResult},
    metadata::{CreateTableOptions, InlinedData, SnapshotFile, TableStatistics},
};
use arrow_schema::SchemaRef;
use cayenne_metastore_actions::{Action, DatasetState, Kind, ObjRef, Record, proto};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use object_store_occ::headlog::{Collector, Group, HeadLog, Opened, Outcome, Poll, Reader, Writer};
use parking_lot::Mutex;
use prost::Message;
use std::sync::Arc;
use tokio::sync::Notify;

tokio::task_local! {
    static REPLICA_CATALOG_VIEW: ReplicaCatalogView;
}

/// The catalog state a provider has adopted for scans, even when the shared
/// log has already followed another commit.
#[derive(Clone)]
pub(crate) struct ReplicaCatalogView {
    pub(crate) followed: crate::catalog::FollowedCommits,
    pub(crate) reader: Arc<DatasetStateReader>,
    domain: Arc<Domain>,
}

impl ReplicaCatalogView {
    pub(crate) async fn scope<F: std::future::Future>(&self, read: F) -> F::Output {
        REPLICA_CATALOG_VIEW.scope(self.clone(), read).await
    }
}

impl Domain {
    /// The dataset this log holds; empty for the name registry.
    pub(super) fn dataset_name(&self) -> &str {
        &self.name
    }

    pub(super) fn is_registry(&self) -> bool {
        self.name.is_empty()
    }

    /// Where the log is, for what it reports.
    pub(super) async fn location(&self) -> String {
        self.inner.take().await.location()
    }

    /// The generation this process writes the log at, while it writes it and
    /// the log accepts changes.
    pub(super) async fn writer_generation(&self) -> Option<u64> {
        let inner = self.inner.take().await;
        match &inner.head {
            Head::Writer(writer) if inner.stop.is_none() && !inner.overtaken() => {
                Some(writer.state().head.lease)
            }
            _ => None,
        }
    }

    /// [`Self::writer_generation`] as of the last time the log's state was
    /// returned: read without waiting for a commit in flight.
    pub(super) fn published_writer_generation(&self) -> Option<u64> {
        let generation = self
            .inner
            .writer_generation
            .load(std::sync::atomic::Ordering::Acquire);
        (generation != 0).then_some(generation)
    }

    /// The generation this process took the log over at and commits under,
    /// while it writes the log: unlike [`Self::writer_generation`], not the
    /// last head read, which may carry a later writer's generation.
    pub(super) async fn own_generation(&self) -> Option<u64> {
        let inner = self.inner.take().await;
        match &inner.head {
            Head::Writer(writer) if inner.stop.is_none() => Some(writer.generation()),
            _ => None,
        }
    }

    /// Take the log over as its writer at `generation`, its unit's lease
    /// generation, from the committed state. Its data writes stay closed: the
    /// unit opens them once every member is taken over. Returns whether this
    /// process did not write the log before.
    ///
    /// A replica keeps serving reads meanwhile: the log opens as its writer
    /// without holding the state, which reads need to follow the head, and a
    /// store whose writes stall would otherwise hold them up for as long as the
    /// attempt lasts. So does a log this process already writes, when `partial`:
    /// its unit was taken over only in part before, so its data writes were
    /// closed already. Otherwise a change to it waits for the takeover
    /// instead of being refused by it.
    pub(super) async fn take_over_at(&self, generation: u64, partial: bool) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        let was_writer = matches!(inner.head, Head::Writer(_)) && inner.stop.is_none();
        self.data_writes.set(false);
        inner.taking_over_at = generation;
        if inner.settled_head().is_some() && (partial || !matches!(inner.head, Head::Writer(_))) {
            let open = inner.writer_open();
            drop(inner);
            let (writer, carried_landed) = open.run(Some(generation), None).await?;
            inner = self.inner.take().await;
            inner.ensure_not_overtaken(&writer)?;
            inner.install_writer(writer, carried_landed);
        } else {
            inner.become_writer(Some(generation)).await?;
        }
        self.name_unit_writer();
        Ok(!was_writer)
    }

    /// Report `writer` as the instance that writes the log, by the identity
    /// its lease names; `None` while it is not known.
    pub(super) fn name_writer(&self, writer: Option<Arc<str>>) {
        self.writer.send_if_modified(|current| {
            let changed = *current != writer;
            *current = writer;
            changed
        });
    }

    /// Name this instance for a unit renewal or takeover only while the unit
    /// is accepted here. The check shares the watch value's lock with decline's
    /// removal of this identity, so a renewal cannot restore it after decline.
    pub(super) fn name_unit_writer(&self) {
        let Some(unit) = &self.unit else {
            return;
        };
        self.writer.send_if_modified(|current| {
            if unit.declined() {
                return false;
            }
            let own = Some(Arc::from(unit.identity()));
            let changed = *current != own;
            *current = own;
            changed
        });
    }

    /// Stop naming this instance as the writer of the log: it no longer
    /// writes it, and while its unit is declined no renewal reads the lease
    /// to name the instance that does, so status would otherwise keep naming
    /// this one. Another instance named as the writer stays named.
    pub(super) fn forget_own_writer(&self) {
        let Some(unit) = &self.unit else {
            return;
        };
        let own = unit.identity();
        self.writer.send_if_modified(|current| {
            let named = current.as_deref() == Some(own);
            if named {
                *current = None;
            }
            named
        });
    }

    /// Follow which instance writes the log, by the identity its unit's lease
    /// names: this instance's own while it writes the log. `None` for a log
    /// without a writer lease.
    pub(super) fn writer_identity(&self) -> Option<tokio::sync::watch::Receiver<Option<Arc<str>>>> {
        self.unit.as_ref().map(|_| self.writer.subscribe())
    }

    /// Another instance, `holder` when the lease names it, holds the unit:
    /// follow its commits as a replica.
    pub(super) async fn step_down(&self, holder: Option<&str>) {
        self.name_writer(holder.map(Arc::from));
        let mut inner = self.inner.take().await;
        if !matches!(inner.head, Head::Writer(_)) {
            return;
        }
        match inner.reload_committed(fenced_message(&self.name)).await {
            Ok(()) => {
                tracing::info!("{}", super::handed_over_message(&self.name, holder));
            }
            Err(error) => {
                inner.stop = Some(Stop::Fenced);
                tracing::warn!("{} {error}", super::handed_over_message(&self.name, holder));
            }
        }
    }

    /// Hand writing over at a commit boundary: stop data writes, commit the
    /// changes accepted so far, then follow the committed state as a replica.
    /// Returns whether this process was writing the log.
    pub(super) async fn hand_over(&self, handoff: Handoff<'_>) -> bool {
        let mut inner = self.inner.take().await;
        if !matches!(inner.head, Head::Writer(_)) {
            drop(inner);
            self.forget_own_writer();
            return false;
        }
        self.data_writes.set(false);
        self.name_writer(handoff.recipient().map(Arc::from));
        if let Err(error) = inner.flush().await {
            tracing::warn!(
                "{} could not save its latest changes before handing writing over, so the next writer resumes its source from the last saved change. Cause: {error}",
                subject(&self.name)
            );
        }
        let refusal = match handoff {
            Handoff::Transfer(_) => fenced_message(&self.name),
            Handoff::Shutdown => super::shutting_down_message(&self.name),
        };
        let reloaded = inner.reload_committed(refusal).await;
        if reloaded.is_err() {
            inner.stop = Some(Stop::Fenced);
        }
        match (handoff, reloaded) {
            (Handoff::Transfer(to), Ok(())) => {
                tracing::info!("{}", super::handed_over_message(&self.name, to));
            }
            (Handoff::Transfer(to), Err(error)) => {
                tracing::warn!("{} {error}", super::handed_over_message(&self.name, to));
            }
            (Handoff::Shutdown, Err(error)) => {
                tracing::debug!(
                    "{} failed to read its committed state during shutdown: {error}",
                    subject(&self.name)
                );
            }
            (Handoff::Shutdown, Ok(())) => {}
        }
        true
    }

    /// Record this log as a member of its unit, whose keeper renews the unit's
    /// lease from now on and opens its data writes once every member is
    /// written.
    pub(super) async fn join_unit(self: &Arc<Self>) {
        if let Some(unit) = &self.unit {
            unit.join(self).await;
        }
    }

    /// Whether this instance declined the log's writer lease
    /// ([`Self::decline_lease`]).
    pub(super) fn declined(&self) -> bool {
        self.declined.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Stop writing this log's unit, and hand its lease back if this instance
    /// holds it, reading every member as a replica from then on: this
    /// instance's Spicepod defines the dataset differently from its copy, so it
    /// must not write the copy, and the instance whose definition matches takes
    /// the unit over without waiting for its lease to lapse. A unit is written
    /// whole or not at all, so the other members of a shared consumer's unit
    /// are handed back with it.
    pub(super) async fn decline_lease(&self) {
        let Some(unit) = &self.unit else {
            return;
        };
        self.declined
            .store(true, std::sync::atomic::Ordering::Release);
        unit.decline().await;
    }

    /// Take back a writer lease this instance declined, now, before a drop: an
    /// explicit drop (`mode: file_create`) replaces the copy whatever it was
    /// built from. A lease another instance holds still leaves this one a
    /// replica, which refuses the drop.
    pub(super) async fn reclaim_declined_lease(&self) {
        let Some(unit) = &self.unit else {
            return;
        };
        if self
            .declined
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            unit.keep().await;
        }
    }

    /// Write this log alone, under its dataset's own lease, for one operation
    /// on this dataset (a drop, or the rebuild after it) while another member
    /// keeps its unit declined here. Its data writes stay closed: the unit's
    /// consumer is not started for some of its datasets only. Returns whether
    /// it does; the caller then ends the operation with [`Self::end_alone`].
    /// `false` when this instance already writes the
    /// log, the unit is not declined by another member, or another instance
    /// holds the dataset's lease.
    /// # Errors
    /// Returns an error when the lease or the log cannot be read or written.
    pub(super) async fn write_alone(&self) -> CatalogResult<bool> {
        let Some(unit) = &self.unit else {
            return Ok(false);
        };
        if self.declined() || self.writer_generation().await.is_some() {
            return Ok(false);
        }
        let prefix = self.inner.take().await.reader.prefix.clone();
        unit.take_alone(self, &prefix).await
    }

    /// End [`Self::write_alone`]: commit what it wrote, follow the log as a
    /// replica, and hand the dataset's own lease back.
    pub(super) async fn end_alone(&self) {
        let Some(unit) = &self.unit else {
            return;
        };
        let prefix = self.inner.take().await.reader.prefix.clone();
        unit.end_alone(self, &prefix).await;
    }

    /// `Err` when this log accepts no change from this instance.
    pub(super) async fn ensure_accepting(&self) -> CatalogResult<()> {
        self.inner.take().await.ensure_accepting()
    }

    /// Take this log's unit again when its lease is free: this instance's
    /// Spicepod defines the dataset as its copy records it.
    pub(super) fn accept_lease(&self) {
        self.declined
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// This log's part of a transaction across datasets: commit its buffered
    /// changes, then a `Prepare` holding the publications' actions. Returns the
    /// footprint. The caller holds [`StateSlot::reserve`]. `generation` is the
    /// one the transaction's intent names; at any other, recovery could take
    /// the coordinator for fenced while this `Prepare` can still land.
    pub(super) async fn prepare(
        &self,
        txn: &str,
        generation: u64,
        publications: &[crate::catalog::CatalogPublication<'_>],
    ) -> CatalogResult<Vec<String>> {
        let mut inner = self.inner.take_reserved().await;
        inner.ensure_accepting()?;
        if inner.writer()?.generation() != generation {
            return Err(CatalogError::InvalidOperationNoSource {
                message: fenced_message(&self.name),
            });
        }
        let mut batch = inner.publication_actions(publications)?;
        inner.stamp(&mut batch);
        let footprint: std::collections::BTreeSet<String> = batch
            .iter()
            .filter_map(|action| action.table_id().map(ToString::to_string))
            .collect();
        let footprint: Vec<String> = footprint.into_iter().collect();
        inner
            .commit_now(Action::new(Kind::Prepare(proto::Prepare {
                txn: txn.to_string(),
                footprint: footprint.clone(),
                actions: Record {
                    committed_unix_ms: 0,
                    actions: batch,
                }
                .encode_to_vec(),
            })))
            .await?;
        Ok(footprint)
    }

    /// The generation a transaction across datasets prepares on this log at.
    /// The caller holds [`StateSlot::reserve`].
    pub(super) async fn preparing_generation(&self) -> CatalogResult<u64> {
        let inner = self.inner.take_reserved().await;
        inner.ensure_accepting()?;
        Ok(inner.writer()?.generation())
    }

    /// Whether this log, which this process writes, holds a transaction across
    /// datasets prepared that no coordinator here will resolve: one whose
    /// coordinator was fenced by the takeover, or whose `Resolve` was.
    pub(super) fn inherits_prepared(&self) -> bool {
        !self.inner.is_reserved()
            && self
                .inner
                .published_by_writer()
                .is_some_and(|published| !published.state.prepared.is_empty())
    }

    /// Whether a transaction this log inherited ([`Self::inherits_prepared`])
    /// has an outcome, which taking the log over again applies. One past its
    /// deadline with none is aborted here.
    pub(super) async fn inherited_outcome(&self) -> CatalogResult<bool> {
        if !self.inherits_prepared() {
            return Ok(false);
        }
        let Some(published) = self.inner.published_by_writer() else {
            return Ok(false);
        };
        let transactions = transactions_beside(&published.prefix, self.is_registry());
        for txn in published.state.prepared.keys() {
            if super::transactions::outcome_past_deadline(&published.store, &transactions, txn)
                .await?
                .is_some()
            {
                // A coordinator here may have resolved it meanwhile.
                return Ok(self.inherits_prepared());
            }
        }
        Ok(false)
    }

    /// Commit the decided outcome of `txn` on this log.
    pub(super) async fn resolve(
        &self,
        txn: &str,
        footprint: Vec<String>,
        commit: bool,
    ) -> CatalogResult<()> {
        self.inner
            .take_reserved()
            .await
            .commit_now(Action::new(Kind::Resolve(proto::Resolve {
                txn: txn.to_string(),
                footprint,
                commit,
            })))
            .await
    }

    /// Every table on this log: its id, its name, and whether it partitions
    /// into child tables.
    pub(super) async fn tables(&self) -> Vec<(String, String, bool)> {
        self.inner
            .take()
            .await
            .reader
            .state
            .tables
            .iter()
            .map(|(id, table)| {
                (
                    id.clone(),
                    table.name.clone(),
                    table.partition_column.is_some(),
                )
            })
            .collect()
    }

    /// The positions whose key names `dataset` (`<store>/<dataset>`), with
    /// their counters.
    pub(super) async fn positions_of(&self, dataset: &str) -> Vec<((String, String), Vec<u8>)> {
        self.inner
            .take()
            .await
            .reader
            .state
            .positions
            .iter()
            .filter(|((source, _), _)| {
                source
                    .split_once('/')
                    .is_some_and(|(_, named)| named == dataset)
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    /// The values under `source`, by partition.
    pub(super) async fn positions_under(&self, source: &str) -> Vec<(String, Vec<u8>)> {
        self.inner
            .take()
            .await
            .reader
            .state
            .positions
            .iter()
            .filter(|((key, _), _)| key == source)
            .map(|((_, partition), value)| (partition.clone(), value.clone()))
            .collect()
    }

    /// List `feature` in the dataset's head, or stop listing it, in a commit of its own, which
    /// is durable when this returns outside a deferred scope. A build that does not know a
    /// listed feature refuses the dataset, so a feature is listed before the state it guards
    /// exists and unlisted once that state is gone. The commit moves the counter
    /// [`HEAD_FEATURE_CHANGES`] under `key`, which every build stores. A head that is as asked
    /// already is left as it is, without a commit.
    pub(super) async fn set_head_feature(
        &self,
        key: &str,
        feature: &'static str,
        listed: bool,
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        if !matches!(inner.head, Head::Writer(_) | Head::Lent) {
            return Err(replica_error(&inner.dataset));
        }
        if feature == object_store_occ::headlog::NEWEST_PAYLOAD
            || !object_store_occ::headlog::KNOWN_FEATURES.contains(&feature)
        {
            return Err(invalid(format!(
                "Failed to change dataset '{}' head feature '{feature}': not a feature the application sets",
                inner.dataset
            )));
        }
        inner.head_features.retain(|(name, _)| *name != feature);
        inner.head_features.push((feature, listed));
        // A lent writer may be committing a head prepared before this was asked, so only a
        // writer at rest shows what the next head holds.
        if let Head::Writer(writer) = &inner.head
            && writer
                .state()
                .head
                .features
                .iter()
                .any(|name| name == feature)
                == listed
        {
            return Ok(());
        }
        let changes = inner
            .reader
            .state
            .positions
            .get(&(key.to_string(), HEAD_FEATURE_CHANGES.to_string()))
            .map(|value| counter_value(key, HEAD_FEATURE_CHANGES, value))
            .transpose()?
            .unwrap_or(0);
        let actions = counter_actions(
            &inner.reader.state,
            key,
            &[(HEAD_FEATURE_CHANGES.to_string(), changes.saturating_add(1))],
        )?;
        inner.commit(actions).await
    }

    /// The features the dataset's committed head lists, as this instance last read or wrote it.
    pub(super) async fn head_features(&self) -> CatalogResult<Vec<String>> {
        let inner = self.inner.take().await;
        match &inner.head {
            Head::Writer(writer) => Ok(writer.state().head.features.clone()),
            Head::Replica(reader) => Ok(reader.state().head.features.clone()),
            // A replicated copy follows committed files at another location;
            // the source's local ingest log is not present in this location.
            Head::ReplicatedCopy => Ok(Vec::new()),
            Head::Lent => Err(lent_error(&inner.dataset)),
        }
    }

    /// Commit `actions` as a change made by a catalog method.
    pub(super) async fn commit_actions(&self, actions: Vec<Action>) -> CatalogResult<()> {
        if actions.is_empty() {
            return Ok(());
        }
        self.inner.take().await.commit(actions).await
    }

    /// Commit `actions`, which register dataset `dataset` under `entry`, only
    /// while `entry` holds no value and the dataset's bookkeeping kept here is
    /// exactly `moved`, checked against the state the commit applies to.
    /// Returns whether it committed. A create that began before the registry
    /// changed writer, and resumed after this instance wrote it again, must
    /// neither replace the folder another instance registered meanwhile nor
    /// leave behind bookkeeping recorded after it moved the rest.
    pub(super) async fn register_if_unregistered(
        &self,
        entry: &(String, String),
        dataset: &str,
        moved: &[((String, String), Vec<u8>)],
        actions: Vec<Action>,
    ) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        let positions = &inner.reader.state.positions;
        let kept = positions
            .iter()
            .filter(|((source, _), _)| {
                source
                    .split_once('/')
                    .is_some_and(|(_, named)| named == dataset)
            })
            .count();
        if positions.contains_key(entry)
            || kept != moved.len()
            || moved
                .iter()
                .any(|(key, value)| positions.get(key) != Some(value))
        {
            return Ok(false);
        }
        inner.commit(actions).await?;
        Ok(true)
    }

    /// Commit `actions`, which unregister the dataset under `entry`, only while
    /// `names_folder` accepts the value of `entry`, checked against the state the commit applies to:
    /// a drop that another instance finished must not unregister the dataset created
    /// since. Returns whether it committed.
    pub(super) async fn unregister_if_named(
        &self,
        entry: &(String, String),
        names_folder: impl Fn(&[u8]) -> CatalogResult<bool>,
        actions: Vec<Action>,
    ) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        let named = match inner.reader.state.positions.get(entry) {
            Some(value) => names_folder(value)?,
            None => false,
        };
        if named {
            inner.commit(actions).await?;
        }
        Ok(named)
    }

    /// The transactions prepared on this log and not yet resolved, with their
    /// footprints.
    pub(super) async fn unresolved(&self) -> Vec<(String, Vec<String>)> {
        self.inner
            .take()
            .await
            .reader
            .state
            .prepared
            .iter()
            .map(|(txn, prepared)| (txn.clone(), prepared.footprint.iter().cloned().collect()))
            .collect()
    }

    /// The files of `table_id`'s snapshot `snapshot_id`, and its index runs
    /// when `with_index_runs`, with the commit of the state they were read
    /// from ([`DatasetStateReader::commit`]) when that state holds the snapshot
    /// live, `None` when it does not: a state can still resolve a snapshot it
    /// replaced. The stamp comes from the same state as the files, never a
    /// later read, which could be at a commit that retired some of them.
    pub(super) async fn snapshot_listing(
        &self,
        table_id: &str,
        snapshot_id: &str,
        with_index_runs: bool,
    ) -> CatalogResult<(
        Option<Vec<crate::metadata::SnapshotFile>>,
        Option<Vec<crate::metadata::IndexRunRecord>>,
        Option<u64>,
    )> {
        let reader = self.read().await?;
        let files = reader.snapshot_files_if_kept(table_id, snapshot_id);
        let runs = with_index_runs.then(|| reader.list_index_runs(table_id));
        #[cfg(test)]
        {
            let pause = self.inner.after_listing_read.lock().take();
            if let Some(pause) = pause {
                pause.await;
            }
        }
        let listed_at = reader
            .is_live_snapshot(table_id, snapshot_id)
            .then_some(reader.commit);
        Ok((files, runs, listed_at))
    }

    /// The state for a read: as of the last change that returned, without
    /// waiting for one in progress ([`StateSlot::published`]). While nothing is
    /// published it waits for the state ([`Self::take_serving`]).
    ///
    /// The state is the committed one, unless the caller reads the buffered
    /// state ([`crate::catalog::read_buffered`]).
    pub(super) async fn read(&self) -> CatalogResult<Arc<DatasetStateReader>> {
        self.ensure_late_arrival_ready()?;
        if let Ok(Some(reader)) = REPLICA_CATALOG_VIEW.try_with(|view| {
            std::ptr::eq(self, Arc::as_ptr(&view.domain)).then(|| Arc::clone(&view.reader))
        }) {
            return Ok(reader);
        }
        let buffered = crate::catalog::reads_buffered();
        // A scope holding a change to this dataset reads it through the
        // state's lease, which serves the scope that change.
        let holds_change =
            crate::catalog::held_changes().is_some_and(|held| held.holds_for(&self.name));
        let published = if holds_change {
            None
        } else if buffered {
            self.inner.published_buffered()
        } else {
            self.inner.published()
        };
        if let Some(published) = published {
            return Ok(published);
        }
        // A returned lease of a log that serves reads holds the state it published.
        Ok(Arc::clone(self.take_serving().await?.state_for_read()))
    }

    pub(super) async fn follow_replica_view(
        self: &Arc<Self>,
        served: u64,
    ) -> CatalogResult<ReplicaCatalogView> {
        self.ensure_late_arrival_ready()?;
        let mut inner = self.inner.take().await;
        let followed = inner.follow(served).await?;
        Ok(ReplicaCatalogView {
            followed,
            reader: Arc::clone(inner.readers_state()),
            domain: Arc::clone(self),
        })
    }

    /// Initialization owns its retry loop, so it must not wait inside a read
    /// while unresolved recovery needs the location to return. Watch lease
    /// returns too: recovery can begin while this read waits for the state.
    pub(super) async fn read_for_initialization(&self) -> CatalogResult<Arc<DatasetStateReader>> {
        self.ensure_late_arrival_ready()?;
        if let Some(published) = self.inner.published() {
            return Ok(published);
        }
        Ok(Arc::clone(
            &self.take_serving_with_retry(true).await?.reader,
        ))
    }

    fn ensure_late_arrival_ready(&self) -> CatalogResult<()> {
        if let Some(follower) = &self.late_arrival_follower
            && !follower.ready()
        {
            return Err(follower.not_ready(self.dataset_name()));
        }
        Ok(())
    }

    /// The state, once the log serves reads. A log stopped by a commit whose
    /// outcome is unknown, or by another instance's takeover, serves none while
    /// its background recovery reads its state back: the state from before the
    /// stop may lack a commit that landed, and a write that reads it back to
    /// learn whether its own commit landed would read that it did not and be
    /// retried, applying the commit twice. The read waits for the recovery
    /// instead, for up to
    /// [`super::NativeCatalogConfig::read_back_wait`], including any wait for
    /// the state the recovery holds, and then fails as the stopped log does.
    /// The wait sends nothing to the store; only the recovery does.
    async fn take_serving(&self) -> CatalogResult<StateLease<'_>> {
        self.take_serving_with_retry(false).await
    }

    /// Keep one deadline while initialization returns unresolved recovery to its
    /// own retry loop. Fencing keeps the same bounded wait as an ordinary read.
    async fn take_serving_with_retry(
        &self,
        retry_unresolved: bool,
    ) -> CatalogResult<StateLease<'_>> {
        let started = tokio::time::Instant::now();
        loop {
            // Registered before the state is taken, so a recovery that returns
            // the lease after this check still wakes the wait below.
            let serving = self.inner.serving.notified();
            tokio::pin!(serving);
            serving.as_mut().enable();
            let inner = self
                .take_bounded_by_read_back(started, retry_unresolved)
                .await?;
            match inner.stop {
                None | Some(Stop::Replica) => return Ok(inner),
                Some(Stop::Unresolved) if retry_unresolved => {
                    return Err(CatalogError::StateRecoveryPending {
                        source: util::retry_strategy::StateRecoveryError::Pending {
                            message: inner.stop_message(Stop::Unresolved),
                        },
                    });
                }
                Some(Stop::Unresolved | Stop::Fenced)
                    if started.elapsed() < inner.config.read_back_wait =>
                {
                    let deadline = started + inner.config.read_back_wait;
                    drop(inner);
                    // Past the deadline the next pass fails as the stopped log does.
                    let _past_deadline = tokio::time::timeout_at(deadline, serving).await;
                }
                Some(Stop::Unresolved) => {
                    return Err(CatalogError::StateRecoveryPending {
                        source: util::retry_strategy::StateRecoveryError::Pending {
                            message: inner.stop_message(Stop::Unresolved),
                        },
                    });
                }
                Some(stop) => return Err(inner.stopped(stop)),
            }
        }
    }

    /// The state, for a read that started at `started`. A log reading its
    /// state back may have lent its state to the recovery, which holds it
    /// across storage requests that can hang: the wait for the state is
    /// bounded too, and past it the read fails as the stopped log does. The log
    /// can start reading its state back while the read waits, behind another
    /// lease or a transaction's reservation, so each returned lease, which
    /// publishes whether it does, checks the bound again.
    async fn take_bounded_by_read_back(
        &self,
        started: tokio::time::Instant,
        retry_unresolved: bool,
    ) -> CatalogResult<StateLease<'_>> {
        loop {
            // Registered before `reading_back` is read: a lease returned after
            // that publishes first, then notifies.
            let returned = self.inner.available.notified();
            tokio::pin!(returned);
            returned.as_mut().enable();
            let reading_back = self.inner.reading_back.lock().clone();
            if retry_unresolved && let Some((Stop::Unresolved, message, _)) = &reading_back {
                return Err(CatalogError::StateRecoveryPending {
                    source: util::retry_strategy::StateRecoveryError::Pending {
                        message: message.clone(),
                    },
                });
            }
            let deadline = reading_back.as_ref().map(|(_, _, wait)| started + *wait);
            tokio::select! {
                biased;
                inner = self.inner.take() => return Ok(inner),
                () = returned => {}
                () = async {
                    match deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some((Stop::Unresolved, message, _)) = &reading_back {
                        return Err(CatalogError::StateRecoveryPending {
                            source: util::retry_strategy::StateRecoveryError::Pending {
                                message: message.clone(),
                            },
                        });
                    }
                    let message = reading_back.map_or_default(|(_, message, _)| message);
                    return Err(CatalogError::InvalidOperationNoSource { message });
                }
            }
        }
    }

    /// The state for a read that must include the writer's latest commit. A
    /// writer's published state does, so the read does not wait; a replica
    /// takes the state and follows the writer's commits first.
    async fn read_followed(&self) -> CatalogResult<Arc<DatasetStateReader>> {
        if !crate::catalog::reads_buffered()
            && let Some(published) = self.inner.published_by_writer()
        {
            return Ok(published);
        }
        Ok(Arc::clone(self.take_followed().await?.state_for_read()))
    }

    /// The state, after following the writer's commits on a replica. Waits for
    /// a stopped log as [`Self::take_serving`] does.
    async fn take_followed(&self) -> CatalogResult<StateLease<'_>> {
        let mut inner = self.take_serving().await?;
        let served = inner.revision;
        if self.late_arrival_follower.is_none() {
            inner.follow(served).await?;
        }
        Ok(inner)
    }

    /// Create an empty log at a new prefix.
    /// # Errors
    /// Returns an error when conditional writes are unsupported or the prefix exists.
    pub(super) async fn create_with_config(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: &str,
        units: Option<&Arc<Units>>,
    ) -> CatalogResult<Self> {
        HeadLog::create(Arc::clone(&store), prefix.clone(), config.log)
            .await
            .map_err(invalid)?;
        Self::open_with_config(store, prefix, config, immediate, anchor, dataset, units).await
    }
    /// Replay committed records, then fence the previous writer with the next
    /// lease. An `immediate` log commits every change when it is made, even
    /// inside a deferred scope. Data paths under `anchor` are recorded relative
    /// to it ([`state_reader::stored_path`]). Under [`Access::Leased`], the
    /// lease of the log's unit in `units` decides whether it opens as the
    /// writer, and its data writes open once the caller joins it to the unit
    /// ([`Self::join_unit`]).
    /// # Errors
    /// Returns an error on invalid history, takeover conflict, or storage failure.
    pub(super) async fn open_with_config(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: &str,
        units: Option<&Arc<Units>>,
    ) -> CatalogResult<Self> {
        let unit = match (config.access, units) {
            (Access::Leased(_), Some(units)) => Some(units.unit_for(dataset, &prefix)),
            (Access::Leased(_), None) => {
                return Err(invalid(format!(
                    "{} has a writer lease but no write unit",
                    subject(dataset)
                )));
            }
            (Access::Writer | Access::Replica, _) => None,
        };
        // A grouped log records its consumer, so an instance opening it
        // before the group is declared again still opens it in the group.
        if unit.is_some()
            && let Some(units) = units
        {
            units.record_consumer(dataset, &prefix).await?;
        }
        let mut config = config;
        let mut generation = None;
        let mut valid_until_boot_ns = None;
        let writer = tokio::sync::watch::Sender::new(None);
        if let Some(unit) = &unit {
            config.access = match unit.open_as(&prefix).await? {
                OpenAs::Writer {
                    generation: at,
                    valid_until_boot_ns: until,
                } => {
                    generation = Some(at);
                    valid_until_boot_ns = Some(until);
                    writer.send_replace(Some(Arc::from(unit.identity())));
                    Access::Writer
                }
                OpenAs::Replica { holder } => {
                    writer.send_replace(holder);
                    Access::Replica
                }
            };
        }
        // A leased log's writes open when its unit is complete.
        let data_writes = match (config.access, &unit) {
            (Access::Writer, None) => crate::catalog::DataWriteGate::open(),
            _ => crate::catalog::DataWriteGate::closed(),
        };
        if let Some(until) = valid_until_boot_ns {
            data_writes.hold_until_boot_ns(until);
        }
        if let Some(unit) = &unit {
            data_writes.name_writers(writer.subscribe(), Arc::from(unit.identity()));
        }
        let (inner, opened, _) = Inner::open(
            store,
            prefix,
            config,
            immediate,
            anchor,
            Arc::from(dataset),
            generation,
            None,
            None,
        )
        .await?;
        Ok(Self::from_opened(
            inner,
            opened,
            data_writes,
            unit,
            writer,
            None,
        ))
    }

    pub(super) async fn open_read_replica(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        mut config: NativeCatalogConfig,
        anchor: Option<Arc<str>>,
        dataset: &str,
        location: super::ReplicatedLocation,
    ) -> CatalogResult<Self> {
        config.access = Access::Replica;
        let (follower, (state, commit), opened) = super::late_arrival::LateArrivalFollower::open(
            Arc::clone(&store),
            prefix.clone(),
            anchor.clone(),
            dataset,
            location,
        )
        .await?;
        let (inner, _) = Inner::assemble(
            store,
            prefix,
            config,
            dataset.is_empty() || config.commit_each_change,
            anchor,
            Arc::from(dataset),
            (
                Head::ReplicatedCopy,
                opened.lease,
                Replayed {
                    state,
                    floor_state: DatasetState::default(),
                    since_floor: Vec::new(),
                    commit,
                    // Unknown: each table's retired set counts as changed at
                    // `commit` ([`DatasetStateReader::retired_changed_at`]).
                    retired_changed: cayenne_metastore_actions::state::SharedMap::new(),
                },
            ),
        );
        Ok(Self::from_opened(
            inner,
            opened,
            crate::catalog::DataWriteGate::closed(),
            None,
            tokio::sync::watch::Sender::new(None),
            Some(Box::new(follower)),
        ))
    }

    fn from_opened(
        mut inner: Inner,
        opened: OpenSummary,
        data_writes: crate::catalog::DataWriteGate,
        unit: Option<Arc<super::unit::UnitLease>>,
        writer: tokio::sync::watch::Sender<Option<Arc<str>>>,
        late_arrival_follower: Option<Box<super::late_arrival::LateArrivalFollower>>,
    ) -> Self {
        let immediate = inner.immediate;
        let name = Arc::clone(&inner.dataset);
        let published = if late_arrival_follower.is_some() {
            Some(Arc::clone(inner.readers_state()))
        } else {
            None
        };
        inner.data_writes = data_writes.clone();
        inner.retake = if unit.is_some() {
            super::Retake::ByLease
        } else {
            super::Retake::Reopen
        };
        Self {
            opened,
            late_arrival_follower,
            folder: String::new(),
            data_writes,
            unit,
            name,
            writer,
            declined: std::sync::atomic::AtomicBool::new(false),
            reopens: tokio::sync::watch::Sender::new(0),
            inner: Arc::new(StateSlot {
                available: Notify::new(),
                lending: std::sync::atomic::AtomicBool::new(false),
                immediate,
                reserved: std::sync::atomic::AtomicBool::new(false),
                writer_generation: std::sync::atomic::AtomicU64::new(inner.writer_generation()),
                inner: Mutex::new(Some(inner)),
                published: arc_swap::ArcSwapOption::from(published),
                published_buffered: arc_swap::ArcSwapOption::empty(),
                replica: std::sync::atomic::AtomicBool::new(false),
                serving: Notify::new(),
                reading_back: Mutex::new(None),
                held_blobs: Arc::default(),
                #[cfg(test)]
                before_load: Mutex::new(None),
                #[cfg(test)]
                between_role_and_state: Mutex::new(None),
                #[cfg(test)]
                after_writer_gate_open: Mutex::new(None),
                #[cfg(test)]
                in_commit_return: Mutex::new(None),
                #[cfg(test)]
                after_commit_return: Mutex::new(None),
                #[cfg(test)]
                after_listing_read: Mutex::new(None),
            }),
        }
    }
}
pub(super) struct Replayed {
    pub(super) state: DatasetState,
    floor_state: DatasetState,
    since_floor: Vec<(u64, Vec<Record>)>,
    /// The commit of the last record `state` holds
    /// ([`DatasetStateReader::commit`]).
    commit: u64,
    /// The commit at which each table's retired set last changed
    /// ([`DatasetStateReader::retired_changed_at`]).
    retired_changed: cayenne_metastore_actions::state::SharedMap<String, u64>,
}
/// Whether `carried`, the prepared attempt of a commit whose outcome is
/// unknown, landed in `opened`, the history `reader` fetched from the head it
/// read ([`Reader::attempt_landed_in`]). An attempt the history does not show
/// landed counts as not landed: after a takeover replaced the version it was
/// read at, here or by another writer, it can no longer land; without one, the
/// caller's log is a replica that acknowledges nothing either way. A history
/// that cannot answer (an attempt of another incarnation) counts the same.
fn carried_landed(
    dataset: &str,
    reader: &Reader,
    opened: &Opened,
    carried: Option<&object_store_occ::headlog::PreparedAttempt>,
) -> bool {
    let Some(attempt) = carried else {
        return false;
    };
    match reader.attempt_landed_in(opened, attempt) {
        Ok(landed) => landed == Some(true),
        Err(error) => {
            tracing::debug!(
                "{} could not read whether a change whose outcome was unknown landed, so the writes that changed it are told it did not: {error}",
                subject(dataset)
            );
            false
        }
    }
}

/// The size a checkpoint page is cut at on average.
const PAGE_TARGET_BYTES: u64 = 16 * 1024;

/// The encoded size from which a record is restated and applied on the rayon
/// pool rather than on the commit's runtime thread. Restating and applying
/// cost about 2.7 µs per file entry in a release build (a 10,000-file
/// compaction about 27 ms), so a record under this, a few dozen file entries,
/// takes on the order of the 100 µs a task may run between `.await`s.
const OFFLOAD_BYTES: usize = 4 * 1024;

/// An encoder that knows no earlier pages. A catalog replaces its encoder
/// rather than reset it, so an upload still encoding with the old one never
/// holds up the caller, and what it encodes is never reused.
fn new_page_encoder() -> Arc<parking_lot::Mutex<cayenne_metastore_actions::PageEncoder>> {
    Arc::new(parking_lot::Mutex::new(
        cayenne_metastore_actions::PageEncoder::new(PAGE_TARGET_BYTES),
    ))
}

pub(super) fn replay_state(opened: Opened) -> CatalogResult<Replayed> {
    let mut state = DatasetState::default();
    if let Some(root) = opened.checkpoint_root {
        state
            .apply(&Record::decode(root).map_err(invalid)?)
            .map_err(invalid)?;
    }
    let floor_state = state.clone();
    // The checkpoint holds every record up to the floor, and the records after
    // it follow in commit order.
    let commit = opened
        .records
        .last()
        .map_or(opened.floor, |entry| entry.commit);
    // What the checkpoint retired, it retired by the floor.
    let mut retired_changed = cayenne_metastore_actions::state::SharedMap::new();
    state_reader::note_retired_changes(
        &mut retired_changed,
        &DatasetState::default(),
        &state,
        opened.floor,
    );
    let mut since_floor = Vec::with_capacity(opened.records.len());
    for entry in opened.records {
        let records = commit_records(entry.record.payload)?;
        let before = state.clone();
        for record in &records {
            state.apply(record).map_err(invalid)?;
        }
        state_reader::note_retired_changes(&mut retired_changed, &before, &state, entry.commit);
        since_floor.push((entry.commit, records));
    }
    if !state.unknown.is_empty() {
        return Err(invalid("unconverted actions in native catalog history"));
    }
    Ok(Replayed {
        state,
        floor_state,
        since_floor,
        commit,
        retired_changed,
    })
}

pub(super) fn commit_records(payload: bytes::Bytes) -> CatalogResult<Vec<Record>> {
    Group::decode(payload)
        .map_err(invalid)?
        .payloads
        .into_iter()
        .map(|payload| Record::decode(payload).map_err(invalid))
        .collect()
}

pub(super) fn commit_time(records: &[Record]) -> Option<u64> {
    records
        .iter()
        .map(|record| record.committed_unix_ms)
        .filter(|ms| *ms > 0)
        .min()
}

/// Most batches the head may list above its floor while a checkpoint uploads
/// beside the commits; past this a commit waits for the upload. A head that
/// lists fewer than twice this many batches (`HeadLogConfig::max_listed_batches`)
/// allows half of them, so a checkpoint that does not land never exhausts it.
const MAX_BATCHES_BEHIND_CHECKPOINT_UPLOAD: usize = 32;

/// A log to open as its writer ([`Inner::writer_open`]), apart from its state,
/// so the state can serve reads while it opens.
struct WriterOpen {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    config: NativeCatalogConfig,
    immediate: bool,
    anchor: Option<Arc<str>>,
    dataset: Arc<str>,
}

impl WriterOpen {
    /// [`Inner::open`] at `generation`, or at the head's next: the log's
    /// writer, with every decided transaction across datasets applied, and
    /// whether the history it replayed shows `carried` landed. A decision that
    /// cannot be read or applied fails the open, so no log is written without it.
    async fn run(
        self,
        generation: Option<u64>,
        carried: Option<&object_store_occ::headlog::PreparedAttempt>,
    ) -> CatalogResult<(Inner, bool)> {
        let (mut writer, _, carried_landed) = Inner::open(
            self.store,
            self.prefix,
            self.config,
            self.immediate,
            self.anchor,
            self.dataset,
            generation,
            None,
            carried,
        )
        .await?;
        writer.resolve_decided_transactions().await?;
        if writer.overtaken() {
            return Err(CatalogError::InvalidOperationNoSource {
                message: fenced_message(&writer.dataset),
            });
        }
        Ok((writer, carried_landed))
    }
}

impl Inner {
    /// Checkpoint at the newest sealed batch once enough batches are listed. The
    /// root is the floor state with every record up to that batch end applied.
    pub(super) async fn maybe_checkpoint(&mut self) -> CatalogResult<()> {
        self.leave_held_view();
        if !matches!(self.head, Head::Writer(_)) {
            return Ok(());
        }
        self.fold_sealed_batches()?;
        // A staged checkpoint uploads beside the commits. Its floor is recorded
        // once the upload has finished, and publishes with the next commit;
        // until then no other checkpoint starts. The head lists a bounded number
        // of batches above its floor, so once an upload falls this far behind,
        // the commit waits for it rather than let the index run out.
        if let Some((at, upload)) = self.checkpoint_upload.take() {
            if !upload.is_finished() && self.batches_above_floor() < self.upload_backlog_bound() {
                self.checkpoint_upload = Some((at, upload));
                return Ok(());
            }
            return self.record_checkpoint_upload(at, upload).await;
        }
        let Head::Writer(writer) = &self.head else {
            return Ok(());
        };
        let head = &writer.state().head;
        let Some(&at) = head.batches.last() else {
            return Ok(());
        };
        let floor = head.floor.max(self.staged_checkpoint);
        let listed = head.batches.iter().filter(|&&end| end > floor).count();
        if at <= floor || listed < self.checkpoint_after_batches() {
            return Ok(());
        }
        // The floor state shares its structure with this copy, so the copy is
        // cheap. The encoding runs on a blocking thread inside the upload, and
        // re-encodes only the pages whose content changed since the last one.
        let state = self.floor_state.clone();
        let encoder = Arc::clone(&self.page_encoder);
        let staged = self
            .writer_mut()?
            .stage_checkpoint_pages(at, move || {
                encoder
                    .lock()
                    .encode(&state)
                    .into_iter()
                    .map(|page| match page.bytes {
                        Some(bytes) => object_store_occ::headlog::PageOut::new(bytes.into()),
                        None => object_store_occ::headlog::PageOut::listed(page.digest, page.len),
                    })
                    .collect()
            })
            .map_err(invalid)?;
        let dataset = Arc::clone(&self.dataset);
        let upload = tokio::spawn(async move {
            let upload = staged.await?;
            tracing::debug!(
                dataset = %dataset,
                at,
                pages = upload.pages,
                bytes = upload.bytes,
                uploaded_pages = upload.uploaded_pages,
                uploaded_bytes = upload.uploaded_bytes,
                repacked_pages = upload.repacked_pages,
                repacked_bytes = upload.repacked_bytes,
                repacked_sparse = upload.repacked_sparse,
                repacked_beyond_max_packs = upload.repacked_beyond_max_packs,
                repacked_order_break = upload.repacked_order_break,
                packs = upload.packs,
                runs = upload.runs,
                index_reads = upload.index_reads,
                cached_index_pages = upload.cached_index_pages,
                checkpoint_bytes = upload.checkpoint_bytes,
                encode_us = upload.encode_us,
                floor_us = upload.floor_us,
                pages_us = upload.pages_us,
                root_us = upload.root_us,
                "checkpoint uploaded"
            );
            Ok(())
        });
        // A head with no room for further batches above its floor records the
        // checkpoint before the next commit, as if it were uploaded in line.
        if self.batches_above_floor() >= self.upload_backlog_bound() {
            return self.record_checkpoint_upload(at, upload).await;
        }
        self.checkpoint_upload = Some((at, upload));
        Ok(())
    }

    /// Fold the records of every sealed batch into the floor state, the state
    /// the next checkpoint encodes.
    ///
    /// This runs at each commit, whether or not a checkpoint is due or one is
    /// uploading: the fold is on the commit's path and takes time with what the
    /// records hold, so a batch at a time keeps it short, and no record is held
    /// in memory past its batch. (The first commit after a log opens folds
    /// every sealed batch the open replayed.) The records leave `since_floor`
    /// whether or not
    /// a checkpoint at this batch end lands: the floor state now holds them,
    /// and a later checkpoint is at this batch end or past it. An upload in
    /// flight encodes its own copy of the state, which this leaves as it was.
    fn fold_sealed_batches(&mut self) -> CatalogResult<()> {
        let Head::Writer(writer) = &self.head else {
            return Ok(());
        };
        let Some(&at) = writer.state().head.batches.last() else {
            return Ok(());
        };
        let folded = self
            .since_floor
            .partition_point(|(commit, _)| *commit <= at);
        for (_, records) in self.since_floor.drain(..folded) {
            for record in &records {
                if let Err(error) = self.floor_state.apply_in_place(record) {
                    // These records already applied to the live state from the
                    // same floor, so the floor state no longer describes the log.
                    self.stop = Some(Stop::Refused);
                    tracing::error!(
                        "{}",
                        refused_change_message(&self.dataset, &error.to_string())
                    );
                    return Err(invalid(error));
                }
            }
        }
        Ok(())
    }

    /// How many sealed batches the head lists before this catalog checkpoints:
    /// its configured cadence, and never more than half of what the head can
    /// list, so a log with a small batch index checkpoints before it fills.
    fn checkpoint_after_batches(&self) -> usize {
        self.config
            .checkpoint_after_batches
            .min(self.config.log.max_listed_batches / 2)
            .max(1)
    }

    /// Wait for the checkpoint upload at `at`, then record its floor, which
    /// publishes with the next commit.
    async fn record_checkpoint_upload(
        &mut self,
        at: u64,
        upload: tokio::task::JoinHandle<object_store_occ::headlog::Result<()>>,
    ) -> CatalogResult<()> {
        let uploaded = upload
            .await
            .map_err(invalid)
            .and_then(|r| r.map_err(invalid));
        if let Err(error) = uploaded {
            // The encoder's pages may not all have landed: the next checkpoint
            // writes every page again.
            self.page_encoder = new_page_encoder();
            return Err(error);
        }
        if let Err(error) = self.writer_mut()?.record_checkpoint(at) {
            // The encoder's pages are not the floor's: the next checkpoint
            // writes every page again.
            self.page_encoder = new_page_encoder();
            return Err(invalid(error));
        }
        self.staged_checkpoint = at;
        self.collect();
        Ok(())
    }

    /// How many batches the head may list above its floor while a checkpoint
    /// uploads beside the commits: half of what the head can list, and at
    /// most [`MAX_BATCHES_BEHIND_CHECKPOINT_UPLOAD`].
    fn upload_backlog_bound(&self) -> usize {
        (self.config.log.max_listed_batches / 2).min(MAX_BATCHES_BEHIND_CHECKPOINT_UPLOAD)
    }

    /// How many batches the head lists above the newest floor this writer has
    /// recorded or staged.
    fn batches_above_floor(&self) -> usize {
        let Head::Writer(writer) = &self.head else {
            return 0;
        };
        let head = &writer.state().head;
        let floor = head.floor.max(self.staged_checkpoint);
        head.batches.iter().filter(|&&end| end > floor).count()
    }

    /// Delete the objects below the floor that no reader can still need, on a
    /// background task, unless a collection of this log is already running.
    /// A failed collection leaves them for the next one.
    fn collect(&self) {
        let Ok(mut collector) = Arc::clone(&self.collector).try_lock_owned() else {
            return;
        };
        tokio::spawn(async move {
            match collector.collect().await {
                Ok(Some(collected)) => tracing::trace!(
                    "Cayenne object-native metastore deleted {} log objects below commit {}",
                    collected.deleted,
                    collected.floor
                ),
                Ok(None) => {}
                Err(error) => tracing::debug!(
                    "Cayenne object-native metastore left log objects below the floor for the next collection: {error}"
                ),
            }
        });
    }

    pub(super) fn table(&self, id: &str) -> CatalogResult<&cayenne_metastore_actions::TableState> {
        self.reader
            .state
            .tables
            .get(id)
            .ok_or_else(|| CatalogError::TableNotFound {
                table_name: id.to_string(),
            })
    }
    /// [`crate::catalog::ensure_snapshot_files_read`] against the manifest of
    /// `snapshot_id` as this state holds it: one range of the table's files,
    /// which are ordered by snapshot. The check runs when called; the returned
    /// future yields its result, once a test's hook has run after a check that
    /// passed, so the hook runs wherever a commit makes the check.
    pub(super) fn check_snapshot_files_read(
        &self,
        id: &str,
        snapshot_id: &str,
        read: &[String],
    ) -> impl Future<Output = CatalogResult<()>> + use<> {
        let checked = self.table(id).and_then(|table| {
            let manifest = table.snapshot_manifest(snapshot_id).unwrap_or_default();
            crate::catalog::ensure_snapshot_files_read(
                id,
                snapshot_id,
                manifest.iter().map(|(path, entry)| (&**path, entry.size)),
                read,
            )
        });
        async move {
            checked?;
            #[cfg(test)]
            crate::catalog::run_after_snapshot_check_hook(crate::catalog::SnapshotCheck::FilesRead)
                .await;
            Ok(())
        }
    }
    /// [`crate::catalog::ensure_table_state_read`] of table `id`'s protected
    /// snapshots and inline entries against what a datalake move read. Runs and
    /// yields as [`Self::check_snapshot_files_read`] does.
    pub(super) fn check_table_state_read(
        &self,
        id: &str,
        read: crate::catalog::DatalakeMoveRead<'_>,
    ) -> impl Future<Output = CatalogResult<()>> + use<> {
        use crate::catalog::{ClearedTableState, ensure_table_state_read};
        let checked = self.table(id).and_then(|table| {
            ensure_table_state_read(
                id,
                ClearedTableState::ProtectedSnapshot,
                table.groups.keys().map(String::as_str),
                read.protected_snapshots,
            )?;
            ensure_table_state_read(
                id,
                ClearedTableState::InlineEntry,
                table.inlined_data.keys().map(String::as_str),
                read.inlined,
            )
        });
        async move {
            checked?;
            #[cfg(test)]
            crate::catalog::run_after_snapshot_check_hook(
                crate::catalog::SnapshotCheck::TableStateRead,
            )
            .await;
            Ok(())
        }
    }
    /// Fails with [`CatalogError::SnapshotReplaced`] unless table `id` points at
    /// `expected`. Runs and yields as [`Self::check_snapshot_files_read`] does.
    pub(super) fn check_snapshot(
        &self,
        id: &str,
        expected: &str,
    ) -> impl Future<Output = CatalogResult<()>> + use<> {
        let checked = self.table(id).and_then(|table| {
            if table.current_snapshot_id == expected {
                Ok(())
            } else {
                Err(CatalogError::SnapshotReplaced {
                    table_id: id.to_string(),
                    replaced: expected.to_string(),
                    current: table.current_snapshot_id.clone(),
                })
            }
        });
        async move {
            checked?;
            #[cfg(test)]
            crate::catalog::run_after_snapshot_check_hook(crate::catalog::SnapshotCheck::Current)
                .await;
            Ok(())
        }
    }
    /// Store `bytes` as a blob of table `table_id`, which must be in the state
    /// ([`Blobs::put`]). The state is held until the commit naming the blob,
    /// so the orphan sweep, which reads the state, cannot run in between.
    pub(super) async fn blob(&self, table_id: &str, bytes: &[u8]) -> CatalogResult<ObjRef> {
        // A log that accepts no change could never commit a reference to the
        // blob, so it does not upload one: a replica writes nothing.
        self.ensure_accepting()?;
        let dir = self.reader.blob_dir(table_id);
        self.blobs().put(dir.as_ref(), bytes).await
    }

    /// Where this log's blobs are stored, for uploads made without its state.
    pub(super) fn blobs(&self) -> Blobs {
        Blobs {
            store: Arc::clone(&self.reader.store),
            prefix: self.reader.prefix.clone(),
        }
    }

    /// The action that sets `stats`, with its blobs stored. Bytes the table's
    /// stored statistics already hold are not uploaded again.
    pub(super) async fn table_stats_action(
        &self,
        stats: &TableStatistics,
    ) -> CatalogResult<Action> {
        let blob =
            match inline_table_stats(&stats.statistics_blob, self.config.log.spill_above_bytes) {
                Some(inline) => inline,
                None => {
                    self.stats_blob(&stats.table_id, &stats.statistics_blob)
                        .await?
                }
            };
        let ndv = match &stats.ndv_sketches {
            Some(bytes) => Some(self.stats_blob(&stats.table_id, bytes).await?),
            None => None,
        };
        Ok(table_stats_action(stats, blob, ndv))
    }

    /// The reference to `bytes` for table `table_id`'s statistics: the stored
    /// one when it holds them, else a new upload.
    pub(super) async fn stats_blob(&self, table_id: &str, bytes: &[u8]) -> CatalogResult<ObjRef> {
        match self.reader.stored_table_stats_blob(table_id, bytes) {
            Some(stored) => Ok(stored),
            None => self.blob(table_id, bytes).await,
        }
    }

    pub(super) async fn commit(&mut self, actions: Vec<Action>) -> CatalogResult<()> {
        self.ensure_accepting()?;
        // A scope whose earlier changes were dropped buffers nothing more: a
        // later commit would save these without them.
        if let Some(scope) = crate::catalog::scope_changes() {
            scope.ensure_kept()?;
        }
        let Some(held) = crate::catalog::held_changes() else {
            return self.commit_applied(actions, false).await;
        };
        // Inside a one-change scope the change waits for the scope's owner,
        // who hands every change of the scope over at once (`commit_held`).
        // A sequence reservation commits now, to the state without the held
        // change: it changes no row, and a reservation the log never recorded
        // would hand the same numbers out again.
        self.leave_held_view();
        if actions
            .iter()
            .all(|action| matches!(action.kind, Some(Kind::AdvanceSeq(_))))
        {
            let committed = self.commit_applied(actions, false).await;
            self.enter_held_view().await;
            return committed;
        }
        // A later write of the scope that rewrote an inline row or a data
        // file's deletes an earlier one also rewrote would have built its
        // rewrite on the state before the earlier one, and committing both
        // would bring back rows the earlier one removed.
        let earlier = held_targets(&held.actions_for(&self.dataset).unwrap_or_default());
        if let Some(target) = held_targets(&actions).intersection(&earlier).next() {
            return Err(invalid(format!(
                "Failed to apply a change to dataset '{}', so the change was not made: two writes of one statement rewrote {target}",
                self.dataset
            )));
        }
        // Stamped once, here: the scope reads the change as it commits.
        let mut actions = actions;
        self.stamp(&mut actions);
        let mut all = held.actions_for(&self.dataset).unwrap_or_default();
        all.extend(actions.iter().cloned());
        let overlay = self.held_overlay(all).await?;
        held.hold(&self.dataset, actions)?;
        self.serve_held_view(&held, overlay);
        Ok(())
    }

    /// Serve `overlay` to the scope holding `held` until the lease drops.
    fn serve_held_view(
        &mut self,
        held: &crate::catalog::HeldChanges,
        overlay: Arc<DatasetStateReader>,
    ) {
        held.set_view(Some(crate::catalog::HeldView {
            base: Arc::clone(&self.reader) as _,
            overlay: Arc::clone(&overlay) as _,
        }));
        self.held_base = Some(std::mem::replace(&mut self.reader, overlay));
    }

    /// The state with `actions`, the changes a one-change scope holds,
    /// applied: what the scope's later reads and writes see.
    async fn held_overlay(&self, actions: Vec<Action>) -> CatalogResult<Arc<DatasetStateReader>> {
        let (_, applied) = self.apply_to_state(actions, false).await?;
        let state = applied.map_err(|error| {
            invalid(format!(
                "Failed to apply a change to dataset '{}', so the change was not made: {error}",
                self.dataset
            ))
        })?;
        Ok(Arc::new(self.reader.with_state(state)))
    }

    /// For a task inside a one-change scope that holds a change to this
    /// dataset, serve the state with that change applied while the task holds
    /// the state ([`super::slot::StateLease`]), so the scope's later writes
    /// build on its earlier ones. Made again when the state changed since
    /// (a sequence reservation, statistics); when the held change no longer
    /// applies, the scope's commit reports a write conflict.
    pub(super) async fn enter_held_view(&mut self) {
        // Only the writer holds changes; a replica's state follows the log.
        if self.held_base.is_some()
            || self.stop.is_some()
            || !matches!(self.head, Head::Writer(_) | Head::Lent)
        {
            return;
        }
        let Some(held) = crate::catalog::held_changes() else {
            return;
        };
        let Some(actions) = held.actions_for(&self.dataset) else {
            return;
        };
        if let Some(view) = held.view()
            && let (Ok(base), Ok(overlay)) = (
                view.base.downcast::<DatasetStateReader>(),
                view.overlay.downcast::<DatasetStateReader>(),
            )
            && Arc::ptr_eq(&base, &self.reader)
        {
            self.held_base = Some(std::mem::replace(&mut self.reader, overlay));
            return;
        }
        if let Ok(overlay) = self.held_overlay(actions).await {
            self.serve_held_view(&held, overlay);
        } else {
            held.set_view(None);
            held.mark_stale();
        }
    }

    /// Undo [`Self::enter_held_view`] before the state is returned or
    /// published, so no other task is served a change that has not committed.
    pub(super) fn leave_held_view(&mut self) {
        if let Some(base) = self.held_base.take() {
            self.reader = base;
        }
    }

    /// Apply `actions`, which a one-change scope held back, as one change and
    /// buffer it. A refused change is this caller's error alone: it never
    /// applied, so the log goes on.
    pub(super) async fn commit_held(&mut self, actions: Vec<Action>) -> CatalogResult<()> {
        self.leave_held_view();
        self.ensure_accepting()?;
        if let Some(scope) = crate::catalog::scope_changes() {
            scope.ensure_kept()?;
        }
        // What the scope read, when it read it from the state this commits to.
        let read = crate::catalog::held_changes()
            .and_then(|held| held.view())
            .and_then(|view| {
                let base = view.base.downcast::<DatasetStateReader>().ok()?;
                Arc::ptr_eq(&base, &self.reader)
                    .then(|| view.overlay.downcast::<DatasetStateReader>().ok())
                    .flatten()
            });
        self.commit_applied(actions, true).await?;
        debug_assert!(
            read.is_none_or(|read| read.state == self.reader.state),
            "a held change commits the state its scope read"
        );
        Ok(())
    }

    /// Apply `actions` as the next change and buffer it. A refused change
    /// stops the log, unless it is a `held` change, stamped when it was held,
    /// whose refusal is its caller's alone.
    async fn commit_applied(&mut self, actions: Vec<Action>, held: bool) -> CatalogResult<()> {
        let mut actions = actions;
        if !held {
            self.stamp(&mut actions);
        }
        // The record applies to this state next, so its files may be named by
        // the snapshots it holds. A transaction's `Prepare` applies later, to
        // a state not known yet, and is not carried. Buffered records publish
        // joined into one, whose own steps (restoring a replaced snapshot made
        // current, rebasing deltas) run once around all of them, so a later
        // record could resolve its source otherwise on replay than here: only
        // a record that publishes first for its tables is carried.
        let tables = self.tables_of(&actions);
        let carry = self
            .pending
            .iter()
            .all(|buffer| buffer.tables.is_disjoint(&tables));
        let (record, applied) = self.apply_next(actions, carry).await?;
        // A change that lost a race to one applied before it leaves the state
        // as it was: its writer plans it again. Not when its scope buffered
        // changes this log has not committed yet: those already apply to the
        // state and would publish without this one, so the log stops as for
        // any other refused record.
        let applied = match applied {
            Err(cayenne_metastore_actions::state::ApplyError::Lost {
                table_id, guard, ..
            }) if crate::catalog::scope_changes_due(&self.outcomes.changed, None).is_empty() => {
                let table = self.reader.state.tables.get(&table_id).map_or_else(
                    || format!("the table with id `{table_id}`"),
                    |table| format!("table '{}'", table.name),
                );
                return Err(CatalogError::ChangeOvertaken {
                    table_id,
                    table,
                    guard,
                });
            }
            applied => applied,
        };
        // Any other refused record is a guard this catalog's own checks should
        // have caught, so the log stops until the process restarts.
        if let Err(error) = applied {
            if held {
                return Err(invalid(format!(
                    "Failed to apply a change to dataset '{}', so the change was not made: {error}",
                    self.dataset
                )));
            }
            self.stop = Some(Stop::Refused);
            let message = refused_change_message(&self.dataset, &error.to_string());
            tracing::error!("{message}");
            return Err(CatalogError::InvalidOperationNoSource { message });
        }
        self.buffer(record).await
    }

    /// Apply `actions` as the next record, restated first as
    /// [`DatasetState::carry_files`] does when `carry`, and return the record
    /// with whether it applied. It applies to a copy, which shares its
    /// structure with the state and replaces it only once the record applies:
    /// a refused record, or a commit dropped while it runs, leaves the state as
    /// it was. A record can name every file of a large table (a compaction
    /// does), and restating and applying it then takes up to hundreds of
    /// milliseconds, so a record of [`OFFLOAD_BYTES`] or more runs on the rayon
    /// pool rather than stall the other tasks on this runtime thread. A smaller
    /// one runs here, so it never waits behind other work on that pool.
    pub(super) async fn apply_next(
        &mut self,
        actions: Vec<Action>,
        carry: bool,
    ) -> CatalogResult<(Record, cayenne_metastore_actions::state::Result<()>)> {
        // A record applies to the state the log has, never a scope's view.
        self.leave_held_view();
        let (actions, applied) = self.apply_to_state(actions, carry).await?;
        let applied = applied.map(|state| {
            self.revision += 1;
            self.advance_state(state);
        });
        if applied.is_ok() {
            self.note_table_changes(&actions);
        }
        Ok((
            Record {
                committed_unix_ms: 0,
                actions,
            },
            applied,
        ))
    }

    /// Apply `actions` to a copy of the state, on the rayon pool when they are
    /// large (see [`Self::apply_next`]), and return them with the new state.
    async fn apply_to_state(
        &self,
        actions: Vec<Action>,
        carry: bool,
    ) -> CatalogResult<(
        Vec<Action>,
        cayenne_metastore_actions::state::Result<DatasetState>,
    )> {
        Ok(if self.apply_bytes(&actions) < OFFLOAD_BYTES {
            let mut actions = actions;
            let applied = self.reader.state.applied_written(&mut actions, carry);
            (actions, applied)
        } else {
            let state = self.reader.state.clone();
            let (send, receive) = tokio::sync::oneshot::channel();
            rayon::spawn(move || {
                let _ = send.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    move || {
                        let mut actions = actions;
                        let applied = state.applied_written(&mut actions, carry);
                        (actions, applied)
                    },
                )));
            });
            match receive.await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(payload)) => {
                    let cause = payload
                        .downcast_ref::<&str>()
                        .map(|cause| (*cause).to_string())
                        .or_else(|| payload.downcast_ref::<String>().cloned())
                        .unwrap_or_default();
                    return Err(invalid(format!(
                        "Failed to apply a change to dataset '{}', so the change was not made: applying it panicked: {cause}",
                        self.dataset
                    )));
                }
                Err(_) => {
                    return Err(invalid(format!(
                        "Failed to apply a change to dataset '{}', so the change was not made: the thread applying it stopped",
                        self.dataset
                    )));
                }
            }
        })
    }

    /// The bytes of actions `actions` apply: their own, and for a `Resolve`
    /// that commits, its prepared record's.
    fn apply_bytes(&self, actions: &[Action]) -> usize {
        actions
            .iter()
            .map(|action| match &action.kind {
                Some(Kind::Resolve(resolve)) if resolve.commit => self
                    .reader
                    .state
                    .prepared
                    .get(&resolve.txn)
                    .map_or(0, |prepared| prepared.actions.len()),
                _ => action.encoded_len(),
            })
            .sum()
    }

    /// Make `state`, the state with the next record applied, the one this log
    /// writes from. The state readers see stays as it is until the change
    /// commits (see [`Self::committed_record`]).
    fn advance_state(&mut self, state: DatasetState) {
        debug_assert!(
            self.held_base.is_none(),
            "a change applies to the log's state, never a scope's view"
        );
        if self.committed.is_none() {
            self.committed = Some(Arc::clone(&self.reader));
        }
        self.reader = Arc::new(self.reader.with_state(state));
    }

    /// The generation this process writes the log at, while it writes it and
    /// the log accepts changes; 0 otherwise.
    pub(super) fn writer_generation(&self) -> u64 {
        match &self.head {
            Head::Writer(writer) if self.stop.is_none() && !self.overtaken() => {
                writer.state().head.lease
            }
            _ => 0,
        }
    }

    /// The committed state, which reads that readers share are served from.
    pub(super) fn readers_state(&self) -> &Arc<DatasetStateReader> {
        self.committed
            .as_ref()
            .or(self.held_base.as_ref())
            .unwrap_or(&self.reader)
    }

    /// The state a read of the current task is served: the buffered one inside
    /// [`crate::catalog::read_buffered`], the committed one otherwise.
    pub(super) fn state_for_read(&self) -> &Arc<DatasetStateReader> {
        if crate::catalog::reads_buffered() {
            &self.reader
        } else {
            self.readers_state()
        }
    }

    /// A commit of `record` was accepted: apply it to the committed state too.
    /// Once nothing applied here waits for a commit, the state is the
    /// committed one again.
    pub(super) fn committed_record(&mut self, commit: u64, record: &Record) {
        debug_assert!(
            self.held_base.is_none(),
            "a commit applies to the log's state, never a scope's view"
        );
        if let Some(committed) = self.committed.as_mut() {
            let committed = Arc::make_mut(committed);
            let before = committed.state.clone();
            if let Err(error) = committed.state.apply(record) {
                // The record applied to the state with every buffered change, and
                // the log holds it now, so the committed state can no longer be
                // told apart: stop, as a refused record does, until reopened.
                self.stop = Some(Stop::Refused);
                let message = refused_change_message(&self.dataset, &error.to_string());
                tracing::error!("{message}");
                return;
            }
            committed.commit = commit;
            committed.note_retired_changes(&before, commit);
        }
        if self.pending.is_empty() && self.in_flight.is_none() {
            // Readers are served this state from here, which holds no change
            // past the one `commit` carried.
            let caught_up = self.committed.take();
            let reader = Arc::make_mut(&mut self.reader);
            reader.commit = commit;
            match caught_up {
                // The same records, so the same retired sets.
                Some(committed) => reader.copy_retired_changes(&committed),
                // The record was applied without a committed state to compare
                // with: every table's retired set counts as changed by it.
                None => reader.note_retired_changes(&DatasetState::default(), commit),
            }
        }
    }

    /// Replace the state with `replayed`, read back from the log.
    fn replace_state(&mut self, replayed: &Replayed) {
        self.held_base = None;
        self.committed = None;
        self.reader = Arc::new(
            self.reader
                .with_state(replayed.state.clone())
                .at_commit(replayed.commit)
                .with_retired_changes(replayed.retired_changed.clone()),
        );
        self.table_changes.clear();
        self.table_changes_base = super::next_table_change();
    }

    /// Record that `actions` applied: each table whose rows, files or deletes
    /// they change gets a new [`Self::table_change_revision`]. Statistics and
    /// sequence reservations change none of them.
    fn note_table_changes(&mut self, actions: &[Action]) {
        for action in actions {
            match action.kind.as_ref() {
                None | Some(Kind::SetTableStats(_) | Kind::AdvanceSeq(_)) => {}
                // A transaction's tables are not named on the action: every
                // table may have changed.
                Some(Kind::Prepare(_) | Kind::Resolve(_)) => {
                    self.table_changes.clear();
                    self.table_changes_base = super::next_table_change();
                }
                Some(_) => {
                    let table = action.table_id().unwrap_or_default().to_string();
                    self.table_changes.insert(table, super::next_table_change());
                }
            }
        }
    }

    /// A number that changes whenever a change to `table_id`'s rows, files
    /// or deletes applies to this log's state, committed or not, or the state
    /// is read back.
    pub(super) fn table_change_revision(&self, table_id: &str) -> u64 {
        self.table_changes
            .get(table_id)
            .copied()
            .unwrap_or(self.table_changes_base)
    }

    /// Set the commit time on the actions that keep one.
    pub(super) fn stamp(&self, actions: &mut [Action]) {
        let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        for action in actions {
            match action.kind.as_mut() {
                Some(Kind::AddInlinedData(row)) => {
                    row.created_at.clone_from(&timestamp);
                }
                Some(Kind::AddInlinedDelete(row)) => {
                    row.created_at = self
                        .reader
                        .state
                        .tables
                        .get(&row.table_id)
                        .and_then(|table| table.inlined_deletes.get(&row.id))
                        .filter(|_| row.idempotent)
                        .map_or_else(|| timestamp.clone(), |existing| existing.created_at.clone());
                }
                _ => {}
            }
        }
    }
}

impl Domain {
    /// [`super::ObjectNativeCatalog::cacheable_files`] for a table this log holds.
    pub(super) async fn cacheable_files(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<super::CacheableFiles>> {
        let inner = self.inner.take().await;
        // A replica's log is stopped for changes only; its state is what the
        // writer committed, unless a batch failed to apply partway and the
        // log is read again on its next follow.
        let stopped = !matches!(inner.stop, None | Some(Stop::Replica));
        if stopped || inner.reread || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        let table = inner.table(table_id)?;
        let size = |size: i64| u64::try_from(size).unwrap_or(0);
        let data = table
            .live_files()
            .into_iter()
            .map(|(path, (_, entry))| super::CommittedFile {
                key: cayenne_metastore_actions::TableState::file_key(path),
                size: size(entry.size),
                seq: entry.max_seq,
            })
            .collect();
        let deletions = table
            .delete_files
            .values()
            // An inline vector has no object to cache.
            .filter(|dv| dv.inline.is_none())
            .map(|dv| super::CommittedFile {
                key: table.delete_file_key(dv),
                size: size(dv.size),
                seq: dv.seq,
            })
            .collect();
        // A retired file keeps its row until its delete, so it is told apart.
        let live = table.live_snapshots();
        let unpublished = table
            .files
            .keys()
            .filter(|(snapshot, _)| !live.contains(snapshot.as_ref()))
            .map(|(_, path)| cayenne_metastore_actions::TableState::file_key(path))
            .filter(|key| !table.retired.contains_key(key))
            .collect();
        Ok(Some(super::CacheableFiles {
            data,
            deletions,
            unpublished,
            retired: table.retired.keys().cloned().collect(),
            commit: inner.readers_state().retired_changed_at(table_id),
        }))
    }

    /// The keys of `table_id`'s retired files that are not deleted yet, for
    /// releasing what the caches hold of them, with the commit at which the
    /// table's retired set last changed in the state they were read from
    /// ([`DatasetStateReader::retired_changed_at`]): no listing of a live
    /// snapshot read at that commit or later names one.
    /// Answers on a replica too, which `retired_files` does not: that read
    /// licenses deletes, while a release only drops cached copies of files no
    /// committed snapshot names. `None` under the same conditions as
    /// [`Self::cacheable_files`].
    pub(super) async fn retired_files_to_release(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(Vec<String>, u64)>> {
        let inner = self.inner.take().await;
        let stopped = !matches!(inner.stop, None | Some(Stop::Replica));
        if stopped || inner.reread || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        Ok(Some((
            inner.table(table_id)?.retired.keys().cloned().collect(),
            inner.readers_state().retired_changed_at(table_id),
        )))
    }

    /// The keys of `table_id`'s retired files, as
    /// [`crate::catalog::MetadataCatalog::retired_files`] reads them, with the
    /// commit at which the table's retired set last changed (see
    /// [`Self::retired_files_to_release`]).
    pub(super) async fn retired_files_at(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(Vec<String>, u64)>> {
        Ok(self
            .retired_file_sizes_at(table_id)
            .await?
            .map(|(files, commit)| (files.into_iter().map(|(key, _)| key).collect(), commit)))
    }

    /// [`Self::retired_files_at`], with the size each file was retired at.
    pub(super) async fn retired_file_sizes_at(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<(Vec<(String, u64)>, u64)>> {
        let inner = self.inner.take().await;
        // Only committed state may license a delete: a buffered change is applied
        // here but may never commit, and a stopped log's last commit may not
        // have landed, or a fenced one belongs to another writer.
        if inner.stop.is_some() || inner.has_uncommitted(table_id) || inner.reserved(table_id) {
            return Ok(None);
        }
        Ok(Some((
            inner
                .table(table_id)?
                .retired
                .iter()
                .map(|(key, size)| (key.clone(), *size))
                .collect(),
            inner.readers_state().retired_changed_at(table_id),
        )))
    }

    /// The runtime's bookkeeping value under `key` (a CDC position, a dataset
    /// checkpoint), kept in the catalog beside the data it describes. On a
    /// replica, the value as of the writer's latest commit: the log follows
    /// the writer first.
    /// # Errors
    /// Returns an error when the catalog must be reopened, or a replica cannot
    /// read the writer's commits.
    pub async fn sidecar_value(&self, key: &str) -> CatalogResult<Option<Vec<u8>>> {
        let reader = self.read_followed().await?;
        Ok(reader
            .state
            .positions
            .get(&(key.to_string(), String::new()))
            .cloned())
    }

    /// The counters kept under `key` by [`Self::advance_sidecar_counters`], by name.
    /// # Errors
    /// Returns an error when the catalog must be reopened.
    pub async fn sidecar_counters(&self, key: &str) -> CatalogResult<Vec<(String, i64)>> {
        let reader = self.read().await?;
        let start = (key.to_string(), "\0".to_string());
        reader
            .state
            .positions
            .range(start..)
            .take_while(|((source, _), _)| source == key)
            .map(|((_, name), value)| Ok((name.clone(), counter_value(key, name, value)?)))
            .collect()
    }

    /// The counter `name` kept under `key` by
    /// [`Self::advance_sidecar_counters`], read by its name alone; `None` when
    /// none was kept, or for the empty name, which is the value of
    /// [`Self::set_sidecar_value`], not a counter.
    /// # Errors
    /// Returns an error when the catalog must be reopened.
    pub async fn sidecar_counter(&self, key: &str, name: &str) -> CatalogResult<Option<i64>> {
        if name.is_empty() {
            return Ok(None);
        }
        let reader = self.read().await?;
        reader
            .state
            .positions
            .get(&(key.to_string(), name.to_string()))
            .map(|value| counter_value(key, name, value))
            .transpose()
    }

    /// Remove the counters `names` kept under `key`, in one commit (or in the
    /// enclosing deferred record); a name with no counter is skipped, and so
    /// is the empty name, which is the value of [`Self::set_sidecar_value`].
    /// # Errors
    /// Returns an error when the commit is not accepted.
    pub(super) async fn clear_sidecar_counters(
        &self,
        key: &str,
        names: &[String],
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        inner.ensure_not_behind()?;
        let actions: Vec<Action> = names
            .iter()
            .filter(|name| {
                !name.is_empty()
                    && inner
                        .reader
                        .state
                        .positions
                        .contains_key(&(key.to_string(), (*name).clone()))
            })
            .map(|name| super::position(key, name, None))
            .collect();
        if actions.is_empty() && inner.stop.is_none() {
            return Ok(());
        }
        inner.commit(actions).await
    }

    /// Change the value under `key` and advance its counters in the same commit.
    /// # Errors
    /// Returns an error when a counter name is empty or the commit is not accepted.
    pub(super) async fn set_sidecar_value_and_counters(
        &self,
        key: &str,
        value: ValueChange,
        counters: &[(String, i64)],
    ) -> CatalogResult<()> {
        let value = match value {
            ValueChange::Keep => None,
            ValueChange::Set(value) => Some(Some(value)),
            ValueChange::Remove => Some(None),
        };
        let mut inner = self.inner.take().await;
        inner.ensure_not_behind()?;
        let mut actions = Vec::new();
        if let Some(value) = value
            && inner
                .reader
                .state
                .positions
                .get(&(key.to_string(), String::new()))
                != value.as_ref()
        {
            actions.push(Action::new(Kind::AdvanceSourcePosition(
                proto::AdvanceSourcePosition {
                    source: key.to_string(),
                    partition: String::new(),
                    clear: value.is_none(),
                    position: value.unwrap_or_default(),
                },
            )));
        }
        actions.extend(counter_actions(&inner.reader.state, key, counters)?);
        if actions.is_empty() && inner.stop.is_none() {
            return Ok(());
        }
        inner.commit(actions).await
    }

    /// Record `files`, all of `table_id`, in their snapshots' manifests and
    /// advance the counters of each `(key, counters)` of `groups` as
    /// [`Self::set_sidecar_value_and_counters`] does, in one commit (or in the
    /// enclosing deferred record): the counters never commit without the
    /// files, nor the files without the counters, whatever other change of
    /// the same table commits meanwhile. The full-text run over the files,
    /// when given, commits with them.
    ///
    /// Only files the table does not name yet are added. When one of `files`
    /// is in any snapshot's manifest, or retired, nothing commits and its path
    /// is returned: naming it again would count its rows twice or make a
    /// retired file live, which the state refuses and which would stop the
    /// log. The check and the commit hold the log, so no retirement lands in
    /// between.
    /// # Errors
    /// Returns an error when a counter name is empty, the table is unknown, or
    /// the commit is not accepted.
    pub(super) async fn add_new_snapshot_files_and_advance_counters(
        &self,
        table_id: &str,
        files: &[SnapshotFile],
        full_text_runs: &[crate::metadata::IndexRunRecord],
        groups: &[(&str, &[(String, i64)])],
        gate: Option<&crate::catalog::DataWriteGate>,
    ) -> CatalogResult<Option<String>> {
        let mut inner = self.inner.take().await;
        // A log that accepts no change may still hold, applied, a change that
        // never committed, until it has read its state back: a file found
        // in that state is not one the table names.
        inner.ensure_accepting()?;
        let table = inner.table(table_id)?;
        // Under the log, which a takeover by this process holds while it
        // closes the gate: a gate that allows the write here saw no takeover
        // since its table opened, and one after this drops what is buffered
        // here, so the files' checks, made by that table, still cover every
        // sweep that could have removed them.
        if let Some(gate) = gate
            && !gate.allows()
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: gate.refusal_during_write(&table.name),
            });
        }
        if let Some(named) = first_named_file(table, files) {
            return Ok(Some(named));
        }
        let mut actions = snapshot_file_actions_with(files, false);
        for run in full_text_runs {
            actions.push(super::publish::full_text_run_action(table_id, run)?);
        }
        for (key, counters) in groups {
            actions.extend(counter_actions(&inner.reader.state, key, counters)?);
        }
        if actions.is_empty() {
            return Ok(None);
        }
        inner.commit(actions).await?;
        Ok(None)
    }

    /// Add `data`, inline entries of `table_id`, at `sequence`, as
    /// [`crate::catalog::MetadataCatalog::commit_inlined_mutation`] adds the
    /// rows of an append, and advance the counters of each `(key, counters)`
    /// of `groups` as [`Self::set_sidecar_value_and_counters`] does, in one
    /// commit (or in the enclosing deferred record): the counters never commit
    /// without the entries, nor the entries without the counters, whatever
    /// other change of the same table commits meanwhile.
    ///
    /// Each entry is added under the id it carries, and its payload goes
    /// into the record as it is, without a copy. When the table already
    /// holds an entry under one of them, nothing commits and that id is
    /// returned: adding it again would hold its rows twice, which the state
    /// refuses and which would stop the log. The check and the commit hold
    /// the log, so no other entry lands in between.
    ///
    /// With `gate`, the write gate of the table that checked the entries,
    /// nothing commits unless the gate allows the write when they are
    /// recorded.
    /// # Errors
    /// Returns an error when an entry carries no id, two of them carry the
    /// same one, one is of another table, a counter name is empty, the table
    /// is unknown, the commit is not accepted, or the gate no longer allows
    /// the write.
    pub(super) async fn add_inlined_data_and_advance_counters(
        &self,
        table_id: &str,
        data: Vec<InlinedData>,
        sequence: i64,
        groups: &[(&str, &[(String, i64)])],
        gate: Option<&crate::catalog::DataWriteGate>,
    ) -> CatalogResult<Option<String>> {
        let mut inner = self.inner.take().await;
        // A log that accepts no change may still hold, applied, a change that
        // never committed, until it has read its state back: an entry found
        // in that state is not one the table holds.
        inner.ensure_accepting()?;
        let table = inner.table(table_id)?;
        // Under the log, as for a batch of files
        // ([`Self::add_new_snapshot_files_and_advance_counters`]): the
        // entries' checks were made by the gate's table. After a takeover
        // since it opened, another instance may have committed the same
        // entries and moved their rows to a file, and the check below, by the
        // ids the table still holds, would no longer find them.
        if let Some(gate) = gate
            && !gate.allows()
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: gate.refusal_during_write(&table.name),
            });
        }
        let mut ids = std::collections::BTreeSet::new();
        for entry in &data {
            if entry.table_id != table_id {
                return Err(invalid("inline data table does not match commit table"));
            }
            if entry.inlined_id.is_empty() {
                return Err(invalid(
                    "an inline entry that commits with counters carries no id",
                ));
            }
            if !ids.insert(entry.inlined_id.as_str()) {
                return Err(invalid(format!(
                    "inline entry id {} is given twice",
                    entry.inlined_id
                )));
            }
        }
        if let Some(held) = data
            .iter()
            .find(|entry| table.inlined_data.contains_key(&entry.inlined_id))
        {
            return Ok(Some(held.inlined_id.clone()));
        }
        let mut actions: Vec<Action> = data
            .into_iter()
            .map(|entry| actions::add_inlined_owned(entry, sequence))
            .collect();
        for (key, counters) in groups {
            actions.extend(counter_actions(&inner.reader.state, key, counters)?);
        }
        if actions.is_empty() {
            return Ok(None);
        }
        inner.commit(actions).await?;
        Ok(None)
    }

    /// The bookkeeping value under `key`, recording `make()` first when there
    /// is none, so concurrent callers all get the one value that was recorded.
    /// On a replica, the value the writer recorded, which may be `None`.
    /// # Errors
    /// Returns an error when the catalog must be reopened, or the commit is
    /// not accepted.
    pub async fn sidecar_value_or_record(
        &self,
        key: &str,
        make: impl FnOnce() -> Vec<u8>,
    ) -> CatalogResult<Option<Vec<u8>>> {
        let mut inner = self.take_followed().await?;
        let position = (key.to_string(), String::new());
        if let Some(value) = inner.reader.state.positions.get(&position) {
            return Ok(Some(value.clone()));
        }
        if !matches!(inner.head, Head::Writer(_) | Head::Lent) {
            return Ok(None);
        }
        let value = make();
        inner
            .commit(vec![super::position(key, "", Some(value.clone()))])
            .await?;
        Ok(Some(value))
    }

    /// Set (`Some`) or remove (`None`) the bookkeeping value under `key`. Setting
    /// the value it already holds commits nothing.
    /// # Errors
    /// Returns an error when the commit is not accepted.
    pub async fn set_sidecar_value(&self, key: &str, value: Option<Vec<u8>>) -> CatalogResult<()> {
        // A saved position commits in the same record as every buffered change
        // before it. Inside a deferred scope it joins the record the scope's
        // `commit_pending` commits; otherwise it commits now.
        let mut inner = self.inner.take().await;
        inner.ensure_not_behind()?;
        if inner.stop.is_none()
            && inner
                .reader
                .state
                .positions
                .get(&(key.to_string(), String::new()))
                == value.as_ref()
        {
            return Ok(());
        }
        let clear = value.is_none();
        inner
            .commit(vec![Action::new(Kind::AdvanceSourcePosition(
                proto::AdvanceSourcePosition {
                    source: key.to_string(),
                    partition: String::new(),
                    position: value.unwrap_or_default(),
                    clear,
                },
            ))])
            .await
    }

    /// Create a table on the log of a dataset that exists, or open the one there is.
    /// A log whose dataset is gone never holds a table again: the drop that removed it
    /// deletes the log's folder, whichever instance writes the log by then. So this
    /// returns [`CatalogError::TableNotFound`] for the dataset, checked against the
    /// state the create commits to.
    pub(super) async fn create_on_existing_dataset(
        &self,
        options: CreateTableOptions,
    ) -> CatalogResult<String> {
        let id = uuid::Uuid::now_v7().to_string();
        let snapshot = uuid::Uuid::now_v7().to_string();
        self.create_identified(options, id, snapshot, true).await
    }

    pub(crate) async fn create_identified(
        &self,
        mut options: CreateTableOptions,
        id: String,
        snapshot: String,
        dataset_exists: bool,
    ) -> CatalogResult<String> {
        if !crate::metastore_layout::is_object_native_data_path(&options.base_path) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: crate::metastore_layout::object_native_data_path_refusal(
                    &options.table_name,
                ),
            });
        }
        options.schema = arrow_tools::map_entries::conforming_schema(options.schema);
        crate::cayenne_catalog::validate_create_table_options(&options)?;
        let mut inner = self.inner.take().await;
        if inner
            .reader
            .state
            .tables
            .values()
            .any(|table| table.name == options.table_name)
        {
            return inner.reopen_table(&options).await;
        }
        if dataset_exists
            && !self.name.is_empty()
            && !inner
                .reader
                .state
                .tables
                .values()
                .any(|table| table.name == *self.name)
        {
            return Err(CatalogError::TableNotFound {
                table_name: self.name.to_string(),
            });
        }
        if !crate::is_object_store_path(&options.base_path) && !options.vortex_config.memory_mode {
            let table_root = std::path::PathBuf::from(&options.base_path).join(&id);
            tokio::fs::create_dir_all(table_root.join(&snapshot)).await?;
            tokio::task::spawn_blocking(move || {
                std::fs::File::open(table_root).and_then(|file| file.sync_all())
            })
            .await??;
        }
        let schema = crate::cayenne_catalog::serialize_schema_ipc_base64(options.schema.as_ref())?;
        // The table is not in the state yet: its directory is the one its
        // record names.
        let dir = inner.reader.datasets.as_ref().and_then(|datasets| {
            state_reader::blob_dir(
                inner.reader.anchor.as_deref(),
                datasets,
                &options.base_path,
                false,
                &id,
            )
        });
        inner.ensure_accepting()?;
        let schema = Some(inner.blobs().put(dir.as_ref(), schema.as_bytes()).await?);
        let primary_key_json = if options.primary_key.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&options.primary_key).map_err(invalid)?)
        };
        let vortex_config_json =
            Some(serde_json::to_string(&options.vortex_config).map_err(invalid)?);
        let (path, path_is_relative) =
            state_reader::stored_path(inner.reader.anchor.as_deref(), &options.base_path);
        let mut actions = vec![Action::new(Kind::CreateTable(proto::CreateTable {
            table_id: id.clone(),
            name: options.table_name,
            path,
            path_is_relative,
            schema,
            primary_key_json,
            on_conflict_json: options.on_conflict.as_ref().map(ToString::to_string),
            partition_column: options.partition_column,
            vortex_config_json,
            current_snapshot_id: snapshot,
            seq: 0,
            snapshot_departures: 0,
        }))];
        // In the record that creates the table, so no build ever sees the
        // table without its spec, and one that predates the spec refuses it.
        if let Some(fields) = &options.vortex_config.partition_spec {
            actions.push(Action::new(Kind::SetPartitionSpec(
                proto::SetPartitionSpec {
                    table_id: id.clone(),
                    fields: fields
                        .iter()
                        .map(|field| proto::PartitionField {
                            name: field.name.clone(),
                            expression: field.expression.clone(),
                            column: field.column.clone(),
                        })
                        .collect(),
                },
            )));
        }
        inner.commit(actions).await?;
        Ok(id)
    }
    pub(super) async fn persist_schema(
        &self,
        table_id: &str,
        schema: &SchemaRef,
        drop_statistics: bool,
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        let Some(name) = inner
            .reader
            .state
            .tables
            .get(table_id)
            .map(|t| t.name.clone())
        else {
            return Ok(());
        };
        refuse_stored_column_name(&inner.reader.get_table(&name).await?, schema)?;
        let schema = crate::cayenne_catalog::serialize_schema_ipc_base64(schema.as_ref())?;
        let reference = inner.blob(table_id, schema.as_bytes()).await?;
        let mut batch = vec![Action::new(Kind::SetSchema(proto::SetSchema {
            table_id: table_id.to_string(),
            schema: Some(reference),
        }))];
        if drop_statistics {
            batch.extend([
                actions::clear_table_stats(table_id),
                Action::new(Kind::ClearColdStats(actions::table(table_id))),
            ]);
        }
        inner.commit(batch).await
    }
}

/// Refuses `evolved` as the schema of `stored` when it adds a column named like
/// the JSON key columns the table's data files store
/// ([`crate::json_shred::added_stored_column_name`]): the files written before
/// it would read their stored values for it instead of NULL. Every schema this
/// metastore commits for an existing table passes here, whichever path widened
/// it.
fn refuse_stored_column_name(
    stored: &crate::metadata::TableMetadata,
    evolved: &arrow_schema::Schema,
) -> CatalogResult<()> {
    if !crate::metastore_layout::is_object_native_data_path(&stored.path) {
        return Ok(());
    }
    match crate::json_shred::added_stored_column_name(&stored.schema, evolved) {
        Some(column) => Err(CatalogError::InvalidOperationNoSource {
            message: format!(
                "Cannot evolve the schema of table '{}' in place: {}",
                stored.table_name,
                crate::json_shred::stored_column_name_refusal(column)
            ),
        }),
        None => Ok(()),
    }
}

impl Inner {
    /// Reopen an existing table under `options`, then check its live snapshots'
    /// data files on disk, as the SQLite catalog does.
    async fn reopen_table(&mut self, options: &CreateTableOptions) -> CatalogResult<String> {
        let table_id = self.reopen_table_settings(options).await?;
        let table = self.reader.get_table(&options.table_name).await?;
        crate::cayenne_catalog::verify_stored_data_files_in(
            &table,
            options.vortex_config.memory_mode,
            options.vortex_config.settings_change,
            options.vortex_config.verifies_data_file_digests(),
            async { Ok(self.reader.get_all_snapshot_sequences(&table.table_id)) },
            |snapshot_id| {
                std::future::ready(Ok(self
                    .reader
                    .get_snapshot_files(&table.table_id, &snapshot_id)))
            },
        )
        .await?;
        Ok(table_id)
    }

    async fn reopen_table_settings(
        &mut self,
        options: &CreateTableOptions,
    ) -> CatalogResult<String> {
        use crate::{
            cayenne_catalog::{
                describe_setting_changes, enables_pk_conflict_detection, identity_setting_changes,
            },
            metadata::SettingsChangeAction,
        };
        let mut stored = self.reader.get_table(&options.table_name).await?;
        let changes = identity_setting_changes(&stored, options);
        if !changes.is_empty() {
            if options.vortex_config.settings_change == SettingsChangeAction::Rebuild {
                return Err(CatalogError::SettingsChangeRequiresRebuild {
                    table_name: options.table_name.clone(),
                    changes: describe_setting_changes(&changes),
                });
            }
            if enables_pk_conflict_detection(&stored, options) {
                return Err(
                    if options.vortex_config.settings_change
                        == SettingsChangeAction::HoldUntilSourceReadable
                    {
                        CatalogError::PkConflictDetectionChangeHeld {
                            table_name: options.table_name.clone(),
                        }
                    } else {
                        CatalogError::PkConflictDetectionEnabledOnExistingTable {
                            table_name: options.table_name.clone(),
                        }
                    },
                );
            }
            return Ok(stored.table_id);
        }
        let normalize = |location: &Option<String>| {
            location
                .as_deref()
                .map(|l| l.trim().trim_end_matches('/').to_string())
                .filter(|l| !l.is_empty())
        };
        let stored_location = normalize(&stored.vortex_config.cold_tier_location);
        let configured_location = normalize(&options.vortex_config.cold_tier_location);
        if let Some(location) = &stored_location
            && configured_location.as_ref() != Some(location)
            && !self.table(&stored.table_id)?.cold.is_empty()
        {
            return Err(CatalogError::ColdTierLocationChanged {
                table_name: stored.table_name.clone(),
                stored: location.clone(),
                configured: configured_location.unwrap_or_else(|| "<unset>".to_string()),
            });
        }
        // Replicas serve the writer's stored settings and schema. Taking the
        // writer lease reloads the dataset and applies this instance's options.
        if !matches!(self.head, Head::Writer(_) | Head::Lent) {
            return Ok(stored.table_id);
        }
        let original_config = serde_json::to_string(&stored.vortex_config).map_err(invalid)?;
        let original_conflict = stored.on_conflict.as_ref().map(ToString::to_string);
        let new_vc = &options.vortex_config;
        // Layout.
        stored
            .vortex_config
            .sort_columns
            .clone_from(&new_vc.sort_columns);
        stored.vortex_config.sort_columns_origin = new_vc.sort_columns_origin;
        stored
            .vortex_config
            .cluster_by
            .clone_from(&new_vc.cluster_by);
        stored
            .vortex_config
            .compression_strategy
            .clone_from(&new_vc.compression_strategy);
        stored.vortex_config.delta_encoding = new_vc.delta_encoding;
        stored
            .vortex_config
            .shard_key_columns
            .clone_from(&new_vc.shard_key_columns);
        stored.vortex_config.pk_conflict_detection = new_vc.pk_conflict_detection;
        stored.on_conflict.clone_from(&options.on_conflict);

        // Runtime.
        stored.vortex_config.scan_concurrency = new_vc.scan_concurrency;
        // A copy an earlier build created with the in-memory CDC tier takes the
        // configured durability when its writer opens it, so its CDC rows become
        // visible only once committed. A replica applies no change and commits
        // nothing, so it keeps the stored one; it takes the configured one when
        // it reopens as the writer.
        if matches!(self.head, Head::Writer(_) | Head::Lent) {
            stored.vortex_config.cdc_durability = new_vc.cdc_durability;
        }
        stored
            .vortex_config
            .cold_tier_location
            .clone_from(&new_vc.cold_tier_location);
        stored.vortex_config.cold_target_file_size_mb = new_vc.cold_target_file_size_mb;
        stored.vortex_config.cold_clustering_run_size_mb = new_vc.cold_clustering_run_size_mb;
        stored.vortex_config.cold_tier_warm_max_bytes = new_vc.cold_tier_warm_max_bytes;
        stored.vortex_config.cold_tier_warm_max_files = new_vc.cold_tier_warm_max_files;
        stored.vortex_config.cold_tier_background_interval_ms =
            new_vc.cold_tier_background_interval_ms;

        let config = serde_json::to_string(&stored.vortex_config).map_err(invalid)?;
        let conflict = stored.on_conflict.as_ref().map(ToString::to_string);
        let mut batch = Vec::new();
        if config != original_config || conflict != original_conflict {
            batch.push(Action::new(Kind::SetConfig(proto::SetConfig {
                table_id: stored.table_id.clone(),
                vortex_config_json: Some(config),
                on_conflict_json: conflict,
            })));
        }
        if !options.vortex_config.schema_evolution.is_disabled() {
            use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
            let constraint_columns = crate::metadata::constraint_columns(
                &stored.primary_key,
                stored.vortex_config.partition_spec.as_deref(),
            );
            let context = EvolutionContext {
                constraint_columns: &constraint_columns,
            };
            if let SchemaEvolution::Widening(plan) =
                classify(&stored.schema, &options.schema, &context)
                && options.vortex_config.schema_evolution.allows(&plan)
            {
                refuse_stored_column_name(&stored, &plan.evolved_schema)?;
                let schema = crate::cayenne_catalog::serialize_schema_ipc_base64(
                    plan.evolved_schema.as_ref(),
                )?;
                let schema = self.blob(&stored.table_id, schema.as_bytes()).await?;
                batch.push(Action::new(Kind::SetSchema(proto::SetSchema {
                    table_id: stored.table_id.clone(),
                    schema: Some(schema),
                })));
                if plan.reinterprets_stored_bounds() {
                    batch.extend([
                        actions::clear_table_stats(&stored.table_id),
                        Action::new(Kind::ClearColdStats(actions::table(&stored.table_id))),
                    ]);
                }
            }
        }
        if !batch.is_empty() {
            self.commit(batch).await?;
        }
        Ok(stored.table_id)
    }
}

/// The `transactions/` folder beside the catalog a log at `prefix` belongs to:
/// the registry's log is `<root>/catalog`, a dataset's `<root>/datasets/<folder>`.
fn transactions_beside(prefix: &Path, registry: bool) -> Path {
    let mut parts: Vec<_> = prefix.parts().collect();
    parts.pop();
    if !registry {
        parts.pop();
    }
    Path::from_iter(parts).join("transactions")
}

impl Inner {
    /// Replay the log at `prefix` and take it over: at `generation`, the
    /// generation its unit's writer lease granted, or else at the head's next.
    /// A head at or past `generation` belongs to a later lease holder, and with
    /// `held`, the generation this process wrote under, a log at a newer one
    /// belongs to another instance: neither is taken over, and the error is
    /// [`FENCED_ON_REOPEN`].
    ///
    /// `carried` is the prepared attempt of a commit whose outcome is unknown;
    /// the third value is whether the history this open replays shows it
    /// landed ([`carried_landed`]).
    #[expect(
        clippy::too_many_arguments,
        reason = "the log's identity, its tuning, how it is taken over and the commit it settles"
    )]
    async fn open(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: Arc<str>,
        generation: Option<u64>,
        held: Option<u64>,
        carried: Option<&object_store_occ::headlog::PreparedAttempt>,
    ) -> CatalogResult<(Self, OpenSummary, bool)> {
        let (reader, opened) = Reader::open(Arc::clone(&store), prefix.clone())
            .await
            .map_err(invalid)?;
        let mut landed = carried_landed(&dataset, &reader, &opened, carried);
        let mut replayed = replay_state(opened)?;
        if config.access == Access::Replica {
            let lease = reader.state().head.lease;
            let (inner, summary) = Self::assemble(
                store,
                prefix,
                config,
                immediate,
                anchor,
                dataset,
                (Head::Replica(Box::new(reader)), lease, replayed),
            );
            return Ok((inner, summary, landed));
        }
        if let Some(held) = held
            && reader.state().head.lease > held
        {
            return Err(CatalogError::InvalidOperationNoSource {
                message: FENCED_ON_REOPEN.to_string(),
            });
        }
        let generation = match generation {
            // The head refuses a takeover at or below its generation; checked
            // here first so a later holder's head reads as fenced, not failed.
            Some(generation) if reader.state().head.lease >= generation => {
                return Err(CatalogError::InvalidOperationNoSource {
                    message: FENCED_ON_REOPEN.to_string(),
                });
            }
            Some(generation) => generation,
            None => reader
                .state()
                .head
                .lease
                .checked_add(1)
                .ok_or_else(|| invalid("catalog lease exhausted"))?,
        };
        let mut writer =
            Writer::take_over(Arc::clone(&store), prefix.clone(), config.log, generation)
                .await
                .map_err(invalid)?;
        writer.set_attempt_horizon(config.attempt_horizon);
        // Takeover fences the old writer. If it committed during replay,
        // rebuild from that fenced head before acknowledging the open. Without
        // a commit in between, the takeover replaced the version the history
        // was read at, so an attempt that history does not show landed can no
        // longer land.
        if writer.state().head.commit != reader.state().head.commit
            || writer.state().head.incarnation != reader.state().head.incarnation
        {
            let (fenced, opened) = Reader::open(Arc::clone(&store), prefix.clone())
                .await
                .map_err(invalid)?;
            if fenced.state().head != writer.state().head
                || fenced.state().version != writer.state().version
            {
                return Err(invalid(
                    "catalog changed during takeover; reopen the catalog",
                ));
            }
            landed = carried_landed(&dataset, &fenced, &opened, carried);
            replayed = replay_state(opened)?;
        }
        let (inner, summary) = Self::assemble(
            store,
            prefix,
            config,
            immediate,
            anchor,
            dataset,
            (Head::Writer(Box::new(writer)), generation, replayed),
        );
        Ok((inner, summary, landed))
    }
    /// Whether a background task has to bring this log back.
    pub(super) fn needs_recovery(&self) -> bool {
        !self.recovering && matches!(self.stop, Some(Stop::Unresolved | Stop::Fenced))
    }
    /// Bring this log back from [`Stop::Unresolved`] by reopening it, or reload
    /// the committed state of a fenced one.
    pub(super) async fn recover(&mut self) -> CatalogResult<()> {
        match self.stop {
            // Under a writer lease, the log follows what committed as a
            // replica, and its unit takes every member over again at a new
            // generation at its next renewal.
            Some(Stop::Unresolved) if self.retake == super::Retake::ByLease => {
                // The lease's takeover settles the attempt: it moves the head
                // to a new generation, so a copy of it can no longer land.
                self.unresolved_attempt = None;
                self.reload_committed(self.stop_message(Stop::Unresolved))
                    .await?;
                tracing::info!(
                    "{} read its state back after an unconfirmed change, and resumes writing once its writer lease takes it over again.",
                    subject(&self.dataset)
                );
                Ok(())
            }
            Some(Stop::Unresolved) => {
                // The generation this writer took the log over at, not the
                // lease in the state it last read: reading the head records its
                // state, which may be another writer's, here or in an earlier
                // attempt at this recovery, and the reopen must not take that
                // generation as its own.
                let held = self.writer()?.generation();
                if self.resolve_unresolved_attempt(held).await? {
                    tracing::info!(
                        "{} read its state back after an unconfirmed change and accepts changes again.",
                        subject(&self.dataset)
                    );
                    return Ok(());
                }
                let carried = self.carried_attempt();
                let reopened = Self::open(
                    Arc::clone(&self.reader.store),
                    self.reader.prefix.clone(),
                    self.config,
                    self.immediate,
                    self.reader.anchor.clone(),
                    Arc::clone(&self.dataset),
                    None,
                    Some(held),
                    carried.as_ref(),
                )
                .await;
                match reopened {
                    Ok((mut reopened, _, carried_landed)) => {
                        reopened.data_writes = self.data_writes.clone();
                        reopened.retake = self.retake;
                        // This recovery keeps running until it succeeds: a
                        // reopened state that stops again must not start
                        // another one when its lease returns.
                        reopened.recovering = self.recovering;
                        // Changes buffered but never committed were never
                        // acknowledged; the reopened state is what committed.
                        // The scopes that buffered them learn they were dropped.
                        // The reopen took the log over at a new generation, so
                        // the unknown commit can no longer land, and the
                        // history it replayed tells whether it did.
                        let message = self.stop_message(Stop::Unresolved);
                        self.drop_unconfirmed(message, carried_landed);
                        self.hand_outcomes_to(&mut reopened);
                        *self = reopened;
                        // A prepared transaction whose decision cannot be read
                        // yet keeps the log stopped, so the next retry reopens
                        // and resolves it again; no other path resolves a
                        // transaction its coordinator left to this log. A
                        // failed `Resolve` commit has stopped the log already
                        // (unresolved, or fenced and now a replica), and that
                        // stop stands.
                        if let Err(error) = self.resolve_decided_transactions().await {
                            if self.stop.is_none() {
                                self.stop = Some(Stop::Unresolved);
                            }
                            return Err(error);
                        }
                        tracing::info!(
                            "{} read its state back after an unconfirmed change and accepts changes again.",
                            subject(&self.dataset)
                        );
                        Ok(())
                    }
                    Err(CatalogError::InvalidOperationNoSource { message })
                        if message == FENCED_ON_REOPEN =>
                    {
                        self.stop = Some(Stop::Fenced);
                        tracing::info!("{}", fenced_message(&self.dataset));
                        self.reload_committed(fenced_message(&self.dataset)).await
                    }
                    Err(error) => Err(error),
                }
            }
            Some(Stop::Fenced) => self.reload_committed(fenced_message(&self.dataset)).await,
            _ => Ok(()),
        }
    }
    /// Learn from the head whether the commit whose outcome stopped the log
    /// landed: one read of the head once the store answers. `Ok(true)` when it
    /// was accepted and the head still ends at it, at the generation `held`
    /// this writer holds: its record is already applied, so the log accepts
    /// changes again with nothing read back. `Ok(false)` otherwise, and the log is
    /// reopened from what committed: no attempt is known, it was rejected or
    /// fenced (another instance moved the head), the head no longer holds the
    /// evidence to tell (past the horizon an attempt is never retried), or the
    /// head has not moved. The attempt is never sent again here: its caller was
    /// told the outcome is unknown and may have dropped what it wrote, so the
    /// reopen takes the log over at a new generation, after which a copy of the
    /// attempt still in flight can no longer land. `Err`, keeping the attempt,
    /// while the head cannot be read.
    async fn resolve_unresolved_attempt(&mut self, held: u64) -> CatalogResult<bool> {
        let Some(unresolved) = self.unresolved_attempt.take() else {
            return Ok(false);
        };
        match self.writer_mut()?.observe(&unresolved.attempt).await {
            Ok(Some(Outcome::Accepted { commit })) => {
                // Only a head that still ends at this commit, at the generation
                // this writer holds, is this writer's state with the commit
                // applied. One another writer moved since, by taking the log
                // over or committing after it, holds changes this state lacks:
                // the reopen reads them, and finds this writer fenced.
                let current = &self.writer()?.state().head;
                if current.commit != commit || current.lease != held {
                    return Ok(false);
                }
                // A prepared transaction may have been decided while this log
                // could not answer: a coordinator that could not learn this
                // log's vote aborts and leaves it to this log. Only the reopen
                // resolves prepared transactions from their decisions.
                if !self.reader.state.prepared.is_empty() {
                    return Ok(false);
                }
                // Changes buffered behind the attempt were answered with its
                // unknown outcome, so their writers may check for them, find
                // them absent and write them again. Resuming here would keep
                // them buffered for the next commit to carry, so only the
                // reopen, which keeps what committed and nothing buffered,
                // resumes this log.
                if !self.pending.is_empty() {
                    return Ok(false);
                }
                self.accepted(commit, unresolved.record).await;
                Ok(true)
            }
            Ok(None | Some(Outcome::Rejected | Outcome::Fenced { .. } | Outcome::Unresolved)) => {
                Ok(false)
            }
            Err(error) => {
                self.unresolved_attempt = Some(unresolved);
                Err(invalid(error))
            }
        }
    }
    /// Apply the recorded outcome of every transaction across datasets the
    /// reopened log holds prepared, as opening the catalog does: a `Resolve`
    /// that did not land (its commit's outcome was unknown) would otherwise keep
    /// the transaction's tables reserved until a restart. A transaction with no
    /// recorded outcome is left to its coordinator until its deadline, and
    /// aborted after it.
    async fn resolve_decided_transactions(&mut self) -> CatalogResult<()> {
        let prepared: Vec<(String, Vec<String>)> = self
            .reader
            .state
            .prepared
            .iter()
            .map(|(txn, prepared)| (txn.clone(), prepared.footprint.iter().cloned().collect()))
            .collect();
        if prepared.is_empty() {
            return Ok(());
        }
        let transactions = transactions_beside(&self.reader.prefix, self.dataset.is_empty());
        for (txn, footprint) in prepared {
            let Some(commit) =
                super::transactions::outcome_past_deadline(&self.reader.store, &transactions, &txn)
                    .await?
            else {
                continue;
            };
            self.commit_now(Action::new(Kind::Resolve(proto::Resolve {
                txn: txn.clone(),
                footprint,
                commit,
            })))
            .await?;
            tracing::info!(
                "{} applied transaction {txn} across datasets ({}) after reading its state back.",
                subject(&self.dataset),
                if commit { "committed" } else { "aborted" }
            );
        }
        Ok(())
    }
    /// Replace the state with the log's committed state, without taking the log
    /// over: a fenced log's reads then show only what committed. A scope whose
    /// buffered change is dropped learns it with `message`, unless the commit
    /// that carried it tells it more.
    pub(super) async fn reload_committed(&mut self, message: String) -> CatalogResult<()> {
        // Another instance writes the log: send no further data write, then
        // follow its commits from what is committed now.
        self.data_writes.set(false);
        let carried = self.carried_attempt();
        let carried_landed = self.reread_as_replica(carried.as_ref()).await?;
        // Unless another writer's takeover fenced it, a commit the history
        // does not show landed may still land: nothing took the log over here.
        // Its scopes are told it did not, which changes nothing for them: this
        // log, now a replica, refuses their acknowledgement points either way.
        self.drop_unconfirmed(message, carried_landed);
        self.stop = Some(Stop::Replica);
        self.config.access = Access::Replica;
        Ok(())
    }

    /// Give the changes' outcomes to `next`, the state that replaces this one,
    /// failing every change still buffered, which `next` does not carry. The
    /// ids keep counting from here, so a write still waiting on a change of
    /// this state never takes a change of `next` for its own.
    fn hand_outcomes_to(&mut self, next: &mut Self) {
        let dropped: Vec<u64> = self
            .pending
            .drain(..)
            .flat_map(|buffer| buffer.ids)
            .collect();
        self.outcomes.failed(
            dropped,
            &format!(
                "{} read its state back from what committed, so a change that had not committed was not saved; retry it.",
                subject(&self.dataset)
            ),
        );
        next.outcomes = std::mem::take(&mut self.outcomes);
    }

    /// Take the log over as its writer at `generation` (the head's next when
    /// `None`): the same open a writer does at startup, which raises the
    /// head's generation so the previous writer's next commit fails, then
    /// replays what committed. Data writes stay as they are; whoever holds the
    /// writer lease opens them.
    async fn become_writer(&mut self, generation: Option<u64>) -> CatalogResult<()> {
        let carried = self.carried_attempt();
        let (writer, carried_landed) = self.writer_open().run(generation, carried.as_ref()).await?;
        self.install_writer(writer, carried_landed);
        Ok(())
    }

    /// What opening this log as its writer needs of it.
    fn writer_open(&self) -> WriterOpen {
        let mut config = self.config;
        config.access = Access::Writer;
        WriterOpen {
            store: Arc::clone(&self.reader.store),
            prefix: self.reader.prefix.clone(),
            config,
            immediate: self.immediate,
            anchor: self.reader.anchor.clone(),
            dataset: Arc::clone(&self.dataset),
        }
    }

    /// Go on as `writer`, this log opened as its writer. Nothing here waits.
    fn install_writer(&mut self, mut writer: Self, carried_landed: bool) {
        writer.data_writes = self.data_writes.clone();
        writer.retake = self.retake;
        writer.revision = self.revision + 1;
        // The takeover moved the head to a new generation, so a commit whose
        // outcome is unknown can no longer land, and the history it replayed
        // tells whether it did.
        self.drop_unconfirmed(not_writer_message(&self.dataset), carried_landed);
        self.hand_outcomes_to(&mut writer);
        *self = writer;
    }

    /// The head this log last read, while it serves reads and has nothing of
    /// its own to settle: a replica, or a writer whose lease is taken again.
    /// `None` for any other log.
    fn settled_head(&self) -> Option<&object_store_occ::headlog::Head> {
        let head = match &self.head {
            Head::Replica(reader) => &reader.state().head,
            Head::Writer(writer) => &writer.state().head,
            Head::ReplicatedCopy | Head::Lent => return None,
        };
        let settled = matches!(self.stop, None | Some(Stop::Replica))
            && !self.recovering
            && self.unresolved_attempt.is_none()
            && self.unconfirmed.is_none()
            && self.in_flight.is_none()
            && self.pending.is_empty();
        settled.then_some(head)
    }

    /// Refuse `writer`, which opened while this log went on serving reads,
    /// when the log has moved past it: another instance took the log
    /// over since, and its commits may be in answers this log already gave, so
    /// installing `writer` would take them back. Refuse it too on a log of
    /// another incarnation, whose generations and commits do not compare: a
    /// folder holds one log ever, so its state was replaced under this instance.
    fn ensure_not_overtaken(&self, writer: &Self) -> CatalogResult<()> {
        let current = match (self.settled_head(), &writer.head) {
            (Some(followed), Head::Writer(opened)) => {
                let opened = &opened.state().head;
                followed.incarnation == opened.incarnation
                    && followed.lease <= opened.lease
                    && followed.commit <= opened.commit
            }
            _ => false,
        };
        if current {
            Ok(())
        } else {
            Err(CatalogError::InvalidOperationNoSource {
                message: fenced_message(&self.dataset),
            })
        }
    }

    /// The prepared attempt of the commit whose outcome is unknown, if it
    /// was prepared.
    fn carried_attempt(&self) -> Option<object_store_occ::headlog::PreparedAttempt> {
        self.unconfirmed
            .as_ref()
            .and_then(|unconfirmed| unconfirmed.attempt.clone())
    }

    /// Drop every buffered change, and the changes a commit that did not land
    /// carried, telling each deferred scope that buffered any of them
    /// ([`crate::catalog::ScopeChanges`]): the log goes on from what committed.
    /// A scope learns it with the error the carrying commit's caller got, or
    /// with `message` when no commit carried its changes.
    ///
    /// `carried_landed` is whether the history the log goes on from shows the
    /// commit whose outcome is unknown landed ([`carried_landed`]): one that
    /// landed keeps its changes, in that history, and its scopes learn
    /// nothing. Otherwise its scopes learn their changes were dropped, as they
    /// do when the history no longer holds the evidence. Nothing here waits,
    /// so the scopes are told in the same step that installs that history.
    pub(super) fn drop_unconfirmed(&mut self, message: String, carried_landed: bool) {
        let unconfirmed = self.unconfirmed.take();
        let pending_message = unconfirmed
            .as_ref()
            .map_or(message, |unconfirmed| unconfirmed.message.clone());
        // The writes waiting on those changes learn it too, each with the
        // same error ([`super::group_commit::BufferOutcomes`]).
        let mut dropped = Vec::new();
        for buffer in std::mem::take(&mut self.pending) {
            dropped.extend(buffer.ids);
            for scope in buffer.scopes {
                scope.dropped_by(&pending_message);
            }
        }
        self.outcomes.failed(dropped, &pending_message);
        let Some(unconfirmed) = unconfirmed else {
            return;
        };
        if !carried_landed {
            for scope in unconfirmed.scopes {
                scope.dropped_by(&unconfirmed.message);
            }
        }
    }
    /// The error a caller gets from a log stopped for `stop`.
    fn stopped(&self, stop: Stop) -> CatalogError {
        let message = self.stop_message(stop);
        match stop {
            Stop::Replica | Stop::Fenced => CatalogError::WrittenByAnotherInstance { message },
            Stop::Unresolved | Stop::Refused => CatalogError::InvalidOperationNoSource { message },
        }
    }
    /// What [`Self::stopped`] says.
    pub(super) fn stop_message(&self, stop: Stop) -> String {
        match stop {
            Stop::Unresolved => format!(
                "{} is reading its state back after a change whose outcome is unknown, so it accepts no change until that finishes; retry shortly.",
                subject(&self.dataset)
            ),
            Stop::Fenced => fenced_message(&self.dataset),
            Stop::Refused => refused_change_message(&self.dataset, "see the earlier error"),
            Stop::Replica => replica_change_message(&self.dataset),
        }
    }
    /// `Err` when this log accepts no change.
    pub(super) fn ensure_accepting(&self) -> CatalogResult<()> {
        match self.stop {
            None => Ok(()),
            Some(stop) => Err(self.stopped(stop)),
        }
    }
}

/// A log's content-addressed blob store. A blob is stored under the hash of
/// its bytes and never changes, so it can be uploaded before the commit that
/// references it; one whose commit fails is left unreferenced.
pub(super) struct Blobs {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl Blobs {
    /// Store `bytes` for a table whose directory in the store is `dir`,
    /// returning the reference a record names them by.
    ///
    /// With a directory, the blob is a new object under it (`blobs/<id>`),
    /// written once and never overwritten, which the table's live keys hold
    /// until a record drops the reference and retires it, and the retirement
    /// sweep deletes after the retention, as it does a data file. A table whose
    /// data path is not a dataset folder's data in the location has no directory
    /// in its store ([`state_reader::blob_dir`]); its blob is named by its digest
    /// under the log's `objects/blobs/`, is not reclaimed while the dataset
    /// lives, and goes with the log's folder when the dataset is dropped.
    pub(super) async fn put(&self, dir: Option<&Path>, bytes: &[u8]) -> CatalogResult<ObjRef> {
        let Some(dir) = dir else {
            let path = self
                .prefix
                .clone()
                .join("objects")
                .join("blobs")
                .join(blake3::hash(bytes).to_hex().as_str());
            self.store
                .put(&path, bytes::Bytes::copy_from_slice(bytes).into())
                .await
                .map_err(invalid)?;
            return Ok(ObjRef::of(bytes));
        };
        let name = blob_key();
        object_store_occ::put_immutable(
            self.store.as_ref(),
            &crate::object_child(dir, &name),
            bytes::Bytes::copy_from_slice(bytes),
        )
        .await
        .map_err(invalid)?;
        Ok(ObjRef::named(bytes, name))
    }

    /// [`Self::put`], with the new object held from before its upload until
    /// the returned hold drops: an upload made without the log's state, whose
    /// commit is still to come, is never taken for an orphan.
    pub(super) async fn put_held(
        &self,
        holds: &Arc<BlobHolds>,
        table_id: &str,
        dir: Option<&Path>,
        bytes: &[u8],
    ) -> CatalogResult<(ObjRef, Option<BlobHold>)> {
        let Some(dir) = dir else {
            return Ok((self.put(None, bytes).await?, None));
        };
        let name = blob_key();
        let hold = holds.hold(table_id, &name);
        object_store_occ::put_immutable(
            self.store.as_ref(),
            &crate::object_child(dir, &name),
            bytes::Bytes::copy_from_slice(bytes),
        )
        .await
        .map_err(invalid)?;
        Ok((ObjRef::named(bytes, name), Some(hold)))
    }
}

/// A new blob's key under its table's directory: `blobs/<id>`, unique to the
/// upload.
fn blob_key() -> String {
    format!("{}/{}", crate::metastore::BLOB_DIR, uuid::Uuid::now_v7())
}

/// The blobs this process uploaded without a dataset log's state and has not
/// committed yet, by table: the keys a commit is still to name. The orphan
/// sweep counts them as named, whatever their age.
#[derive(Default)]
pub(crate) struct BlobHolds(
    parking_lot::Mutex<std::collections::HashMap<String, std::collections::BTreeSet<String>>>,
);

impl BlobHolds {
    fn hold(self: &Arc<Self>, table_id: &str, key: &str) -> BlobHold {
        self.0
            .lock()
            .entry(table_id.to_string())
            .or_default()
            .insert(key.to_string());
        BlobHold {
            holds: Arc::clone(self),
            table_id: table_id.to_string(),
            key: key.to_string(),
        }
    }

    /// The keys held for `table_id`.
    pub(crate) fn held(&self, table_id: &str) -> Vec<String> {
        self.0
            .lock()
            .get(table_id)
            .map_or_default(|keys| keys.iter().cloned().collect())
    }
}

/// Holds one uploaded blob until it drops ([`BlobHolds`]).
pub(crate) struct BlobHold {
    holds: Arc<BlobHolds>,
    table_id: String,
    key: String,
}

impl Drop for BlobHold {
    fn drop(&mut self) {
        let mut holds = self.holds.0.lock();
        if let Some(keys) = holds.get_mut(&self.table_id) {
            keys.remove(&self.key);
            if keys.is_empty() {
                holds.remove(&self.table_id);
            }
        }
    }
}

/// The largest column statistics a statistics record carries itself
/// ([`ObjRef::carrying`]). A table's column statistics change with nearly every
/// record, so stored as an object they would leave one object per record
/// until the retirement sweep deletes it; carried in the record, the record
/// that replaces them leaves nothing. Their size grows with the table's
/// columns; a table wider than this stores them as an object. At most half
/// the head log's spill threshold ([`inline_table_stats`]), so a statistics
/// record that carries them stays in the log's window instead of spilling to
/// an object of its own. A record that also names many files its NDV
/// sketches newly cover can still spill.
pub(super) const INLINE_TABLE_STATS_MAX_BYTES: usize = 8 * 1024;

/// The reference a statistics record carries column statistics `bytes` in,
/// when they are small enough: [`INLINE_TABLE_STATS_MAX_BYTES`], and at most
/// half the log's `spill_above_bytes`.
pub(super) fn inline_table_stats(bytes: &[u8], spill_above_bytes: usize) -> Option<ObjRef> {
    (bytes.len() <= INLINE_TABLE_STATS_MAX_BYTES.min(spill_above_bytes / 2))
        .then(|| ObjRef::carrying(bytes))
}

/// The action that sets `stats`, whose blobs are stored as `blob` and `ndv`.
pub(super) fn table_stats_action(
    stats: &TableStatistics,
    blob: ObjRef,
    ndv: Option<ObjRef>,
) -> Action {
    Action::new(Kind::SetTableStats(proto::SetTableStats {
        table_id: stats.table_id.clone(),
        blob: Some(blob),
        ndv,
        num_rows: stats.num_rows,
        exact: stats.num_rows_exact,
        sketched: stats.sketched_files.clone(),
    }))
}

/// The refusal [`Inner::open`] returns when another instance holds a newer lease.
const FENCED_ON_REOPEN: &str = "another instance holds the log's newer lease";

impl Inner {
    /// The log `head` holds, from what it `replayed`: a writer at lease
    /// generation `lease`, or a replica of the log at it. Its gate is set by the
    /// caller, which owns the log's shared one.
    fn assemble(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: Arc<str>,
        (head, lease, replayed): (Head, u64, Replayed),
    ) -> (Self, OpenSummary) {
        let Replayed {
            state,
            floor_state,
            since_floor,
            commit,
            retired_changed,
        } = replayed;
        let opened = OpenSummary {
            replayed: since_floor.len(),
            lease,
        };
        let stop = match head {
            Head::Writer(_) | Head::Lent => None,
            Head::Replica(_) | Head::ReplicatedCopy => Some(Stop::Replica),
        };
        let datasets = super::registry::datasets_of_log(&prefix, &dataset);
        (
            Self {
                collector: Arc::new(tokio::sync::Mutex::new(Collector::new(
                    Arc::clone(&store),
                    prefix.clone(),
                    config.retain_below_floor,
                ))),
                reader: Arc::new(
                    DatasetStateReader::from_state(state, store, prefix)
                        .with_anchor(anchor)
                        .with_datasets(datasets)
                        .at_commit(commit)
                        .with_retired_changes(retired_changed),
                ),
                head,
                head_features: Vec::new(),
                revision: 0,
                followed_revisions: std::collections::VecDeque::new(),
                timed_followed_revision: None,
                reread: false,
                data_writes: crate::catalog::DataWriteGate::closed(),
                stop,
                recovering: false,
                taking_over_at: 0,
                unresolved_attempt: None,
                unconfirmed: None,
                retake: super::Retake::Reopen,
                dataset,
                config,
                floor_state,
                since_floor,
                staged_checkpoint: 0,
                page_encoder: new_page_encoder(),
                checkpoint_upload: None,
                pending: Vec::new(),
                in_flight: None,
                joining: std::collections::BTreeMap::new(),
                committed: None,
                outcomes: super::group_commit::BufferOutcomes::default(),
                immediate,
                table_changes: std::collections::HashMap::new(),
                table_changes_base: super::next_table_change(),
                held_base: None,
            },
            opened,
        )
    }

    /// Where the log is, for what it reports.
    fn location(&self) -> String {
        self.reader
            .anchor
            .as_deref()
            .map_or_else(|| self.reader.prefix.to_string(), str::to_string)
    }

    /// Tell the writer which head features were asked to be listed or not
    /// ([`Domain::set_head_feature`]), before a commit is prepared with it.
    pub(super) fn follow_head_features(&mut self) -> CatalogResult<()> {
        if let Head::Writer(writer) = &mut self.head {
            for (feature, listed) in &self.head_features {
                writer.set_feature(feature, *listed).map_err(|error| {
                    CatalogError::InvalidOperationNoSource {
                        message: format!(
                            "Failed to change dataset '{}' head feature '{feature}': {error}",
                            self.dataset
                        ),
                    }
                })?;
            }
        }
        Ok(())
    }

    /// The head writer, which only the instance that writes the log has.
    pub(super) fn writer(&self) -> CatalogResult<&Writer> {
        match &self.head {
            Head::Writer(writer) => Ok(writer),
            Head::Replica(_) | Head::ReplicatedCopy => Err(replica_error(&self.dataset)),
            Head::Lent => Err(lent_error(&self.dataset)),
        }
    }

    pub(super) fn writer_mut(&mut self) -> CatalogResult<&mut Writer> {
        match &mut self.head {
            Head::Writer(writer) => Ok(writer),
            Head::Replica(_) | Head::ReplicatedCopy => Err(replica_error(&self.dataset)),
            Head::Lent => Err(lent_error(&self.dataset)),
        }
    }

    /// On a replica, apply the commits the writer made since this log last
    /// read its head: one conditional GET when nothing changed. Returns the
    /// log's revision afterwards, and when the writer built the oldest record
    /// after revision `served` to commit it. The writer's own state is current
    /// while its data-write gate is open; once the gate has closed, see
    /// [`Self::confirm_writer_current`].
    pub(super) async fn follow(
        &mut self,
        served: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        if matches!(self.head, Head::Writer(_) | Head::Lent) {
            return self.confirm_writer_current(served).await;
        }
        let Head::Replica(reader) = &mut self.head else {
            // Only the copy's follower reads its head.
            return Ok(self.followed(served));
        };
        let poll = if self.reread {
            Poll::Reopen
        } else {
            reader.poll().await.map_err(super::read_failure)?
        };
        match poll {
            Poll::Unchanged | Poll::NotArrived => {}
            Poll::Records(entries) => {
                if entries.is_empty() {
                    return Ok(self.followed(served));
                }
                // A failed replay publishes none of the batch.
                let published_ms = reader.published_ms();
                self.leave_held_view();
                let mut followed = DatasetStateReader::clone(&self.reader);
                let (oldest, latest) = match Self::apply_followed(&mut followed, entries) {
                    Ok(times) => times,
                    Err(error) => {
                        self.reread = true;
                        return Err(error);
                    }
                };
                self.reader = Arc::new(followed);
                self.revision += 1;
                self.note_followed_revision(oldest.or(Some(published_ms)), latest);
                // A replica's state is what the writer committed.
                self.committed = None;
            }
            Poll::Reopen => {
                // The writer checkpointed past this replica's cursor and the
                // records in between may be collected, or a batch failed to
                // apply after changing part of the state: read the log again.
                self.reread_as_replica(None).await?;
                self.reread = false;
            }
        }
        Ok(self.followed(served))
    }

    /// A writer's state is current while its data-write gate is open: no other
    /// instance takes the log over before the gate closes, a margin ahead of
    /// the lease. Once it has closed (the lease lapsed before a renewal, or was
    /// handed back) another instance may have taken over and committed, so the
    /// writer reads the shared head: unchanged, its state is still current;
    /// changed, it reads what committed and serves it as a replica until it
    /// holds the lease again. A head it cannot read fails the query rather
    /// than answer from a state it could not confirm.
    async fn confirm_writer_current(
        &mut self,
        served: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        let Head::Writer(writer) = &self.head else {
            return Ok(self.followed(served));
        };
        // The head this writer last read may already be a later writer's, whose
        // commits this state lacks: unchanged since then is not current.
        let raised = if self.overtaken() {
            writer.state().head.lease
        } else {
            if self.data_writes.allows() {
                return Ok(self.followed(served));
            }
            let Some(head) = writer.changed_head().await.map_err(super::read_failure)? else {
                return Ok(self.followed(served));
            };
            head.lease
        };
        let taken_over = raised > writer.generation() && raised != self.taking_over_at;
        self.reload_committed(fenced_message(&self.dataset)).await?;
        if taken_over {
            tracing::info!("{}", super::handed_over_message(&self.dataset, None));
        }
        Ok(self.followed(served))
    }

    /// Refuse a change that may commit nothing because this state already
    /// holds it, on a writer whose state lacks a later writer's commits.
    fn ensure_not_behind(&self) -> CatalogResult<()> {
        if self.overtaken() {
            return Err(self.stopped(Stop::Fenced));
        }
        Ok(())
    }

    /// Whether the head this writer last read is a later writer's.
    pub(super) fn overtaken(&self) -> bool {
        matches!(&self.head, Head::Writer(writer) if writer.state().head.lease > writer.generation())
    }

    /// Remember when the writer built the current revision's oldest record to
    /// commit it, at `oldest_ms`.
    fn note_followed_revision(&mut self, oldest_ms: Option<u64>, latest_ms: Option<u64>) {
        if let Some(oldest_ms) = oldest_ms {
            if self.followed_revisions.len() >= super::FOLLOWED_REVISIONS_KEPT {
                self.followed_revisions.pop_front();
            }
            self.followed_revisions
                .push_back((self.revision, oldest_ms));
        }
        if let Some(latest_ms) = latest_ms {
            self.timed_followed_revision = Some((self.revision, latest_ms));
        }
    }

    /// The revision, and when the writer built the oldest unserved record to
    /// commit it, for a table serving revision `served`.
    pub(super) fn followed(&self, served: u64) -> crate::catalog::FollowedCommits {
        let oldest_unserved_ms = if served == self.revision {
            None
        } else {
            self.followed_revisions
                .iter()
                .find(|(revision, _)| *revision > served)
                .or_else(|| {
                    (served == u64::MAX)
                        .then(|| self.followed_revisions.back())
                        .flatten()
                })
                .map(|(_, ms)| *ms)
        };
        crate::catalog::FollowedCommits {
            revision: self.revision,
            oldest_unserved_ms,
            timed_revision: self.timed_followed_revision,
        }
    }

    pub(super) fn adopt_arrived_version(
        &mut self,
        state: DatasetState,
        commit: u64,
        committed_ms: Option<u64>,
    ) {
        self.leave_held_view();
        let reader = Arc::make_mut(&mut self.reader);
        let before = std::mem::replace(&mut reader.state, state);
        reader.commit = commit;
        reader.note_retired_changes(&before, commit);
        self.committed = None;
        self.revision += 1;
        self.note_followed_revision(committed_ms, committed_ms);
    }

    /// Read the committed log again from its head and follow it from there as
    /// a replica.
    /// Whether the history read shows `carried` landed ([`carried_landed`]).
    async fn reread_as_replica(
        &mut self,
        carried: Option<&object_store_occ::headlog::PreparedAttempt>,
    ) -> CatalogResult<bool> {
        let (reader, opened) =
            Reader::open(Arc::clone(&self.reader.store), self.reader.prefix.clone())
                .await
                .map_err(super::read_failure)?;
        let landed = carried_landed(&self.dataset, &reader, &opened, carried);
        // The records after the floor carry their commit times. Commits folded
        // into the checkpoint are older, so a lag measured from these is a
        // lower bound.
        let replayed = replay_state(opened)?;
        let oldest = replayed
            .since_floor
            .first()
            .and_then(|(_, records)| commit_time(records))
            .or(Some(reader.published_ms()));
        let latest = replayed
            .since_floor
            .last()
            .and_then(|(_, records)| commit_time(records));
        self.replace_state(&replayed);
        self.revision += 1;
        self.note_followed_revision(oldest, latest);
        self.floor_state = replayed.floor_state;
        self.since_floor = replayed.since_floor;
        // An upload staged from the replaced floor state is not recorded.
        self.checkpoint_upload = None;
        self.page_encoder = new_page_encoder();
        self.head = Head::Replica(Box::new(reader));
        Ok(landed)
    }

    /// Apply records followed from the writer to `reader`, at each entry's
    /// commit, and retain the oldest and newest commit times for lag
    /// reporting.
    fn apply_followed(
        reader: &mut DatasetStateReader,
        entries: Vec<object_store_occ::headlog::RecordWithCommit>,
    ) -> CatalogResult<(Option<u64>, Option<u64>)> {
        let mut oldest: Option<u64> = None;
        let mut latest = None;
        for entry in entries {
            let records = commit_records(entry.record.payload)?;
            latest = commit_time(&records);
            if let Some(time) = latest {
                oldest = Some(oldest.map_or(time, |prior| prior.min(time)));
            }
            let before = reader.state.clone();
            for record in &records {
                reader.state.apply(record).map_err(invalid)?;
            }
            reader.commit = entry.commit;
            reader.note_retired_changes(&before, entry.commit);
        }
        Ok((oldest, latest))
    }
}

/// Only a caller that buffers takes the state while the head writer is lent
/// ([`super::slot::StateSlot::take`]), so this is a bug if reached.
fn lent_error(dataset: &str) -> CatalogError {
    CatalogError::InvalidOperationNoSource {
        message: format!(
            "{} could not commit a change because another commit had its writer; retry the change.",
            subject(dataset)
        ),
    }
}

fn replica_error(dataset: &str) -> CatalogError {
    CatalogError::WrittenByAnotherInstance {
        message: replica_change_message(dataset),
    }
}

/// The counter a change of the head's features moves ([`Domain::set_head_feature`]).
const HEAD_FEATURE_CHANGES: &str = "head_feature_changes";

/// The count that the counter `name` under `key` stores as `value`.
fn counter_value(key: &str, name: &str, value: &[u8]) -> CatalogResult<i64> {
    let bytes = value
        .try_into()
        .map_err(|_| invalid(format!("counter '{name}' under '{key}' is not 8 bytes")))?;
    Ok(i64::from_be_bytes(bytes))
}

/// The actions that move each named counter under `key` up to its given value,
/// keeping the larger of the stored and given values; none for a counter
/// already at or past it. A counter that does not read is refused.
fn counter_actions(
    state: &DatasetState,
    key: &str,
    counters: &[(String, i64)],
) -> CatalogResult<Vec<Action>> {
    let mut highest = std::collections::BTreeMap::<&str, i64>::new();
    for (name, count) in counters {
        if name.is_empty() {
            return Err(invalid(format!("a counter under '{key}' has no name")));
        }
        let entry = highest.entry(name.as_str()).or_insert(*count);
        *entry = (*entry).max(*count);
    }
    let mut actions = Vec::new();
    for (name, count) in highest {
        let stored = state
            .positions
            .get(&(key.to_string(), name.to_string()))
            .map(|value| counter_value(key, name, value))
            .transpose()?;
        if stored.is_some_and(|stored| stored >= count) {
            continue;
        }
        actions.push(Action::new(Kind::AdvanceSourcePosition(
            proto::AdvanceSourcePosition {
                source: key.to_string(),
                partition: name.to_string(),
                position: count.to_be_bytes().to_vec(),
                clear: false,
            },
        )));
    }
    Ok(actions)
}

/// The actions that record `files` in their snapshots' manifests, one per
/// `(table, snapshot)`, replacing rows a snapshot already names.
/// The path of the first of `files` that `table` names already: in any
/// snapshot's manifest, or retired.
fn first_named_file(
    table: &cayenne_metastore_actions::TableState,
    files: &[SnapshotFile],
) -> Option<String> {
    if let Some(retired) = files.iter().find(|file| {
        table
            .retired
            .contains_key(&cayenne_metastore_actions::TableState::file_key(
                &file.file_path,
            ))
    }) {
        return Some(retired.file_path.clone());
    }
    files
        .iter()
        .filter_map(|file| {
            let path = file.file_path.as_str();
            Some((table.files.first_snapshot_with(path)?, path))
        })
        .min()
        .map(|(_, path)| path.to_string())
}

pub(super) fn snapshot_file_actions(files: &[SnapshotFile]) -> Vec<Action> {
    snapshot_file_actions_with(files, true)
}

/// The actions that add `files` to their snapshots' manifests; with `upsert`
/// false, the state refuses one a snapshot already names.
fn snapshot_file_actions_with(files: &[SnapshotFile], upsert: bool) -> Vec<Action> {
    let mut groups: Vec<(&str, &str, Vec<SnapshotFile>)> = Vec::new();
    for file in files {
        match groups
            .iter_mut()
            .find(|(table, snapshot, _)| *table == file.table_id && *snapshot == file.snapshot_id)
        {
            Some((_, _, rows)) => rows.push(file.clone()),
            None => groups.push((&file.table_id, &file.snapshot_id, vec![file.clone()])),
        }
    }
    groups
        .iter()
        .map(|(table, snapshot, rows)| actions::add_files(table, snapshot, rows, upsert))
        .collect()
}

/// The inline rows and data files' deletes `actions` rewrite: what a later
/// write of the same one-change scope must not rewrite again.
fn held_targets(actions: &[Action]) -> std::collections::BTreeSet<String> {
    let mut targets = std::collections::BTreeSet::new();
    for action in actions {
        match action.kind.as_ref() {
            Some(Kind::UpdateInlinedData(update)) => {
                targets.insert(format!("inline row {}", update.id));
            }
            Some(Kind::RemoveInlinedData(remove)) => {
                targets.extend(remove.ids.iter().map(|id| format!("inline row {id}")));
            }
            Some(Kind::AddDeleteFiles(add) | Kind::AddInlineDeleteFiles(add)) => {
                targets.extend(
                    add.files
                        .iter()
                        .filter_map(|file| file.source.as_ref())
                        .map(|source| format!("the deletes of data file {source}")),
                );
            }
            _ => {}
        }
    }
    targets
}

#[cfg(test)]
mod tests {
    /// Column statistics carried in a record take at most half the head
    /// log's spill threshold, leaving room for the rest of the record: the
    /// default threshold carries up to the cap, a smaller one less.
    #[test]
    fn carried_column_statistics_leave_room_under_the_spill_threshold() {
        let spill = object_store_occ::headlog::HeadLogConfig::default().spill_above_bytes;
        assert!(2 * super::INLINE_TABLE_STATS_MAX_BYTES <= spill);
        let carried = |len: usize, spill: usize| {
            super::inline_table_stats(&vec![0; len], spill)
                .is_some_and(|reference| reference.inline.is_some())
        };
        assert!(carried(super::INLINE_TABLE_STATS_MAX_BYTES, spill));
        assert!(!carried(super::INLINE_TABLE_STATS_MAX_BYTES + 1, spill));
        assert!(carried(50, 100));
        assert!(!carried(51, 100));
    }

    use super::super::unit::Units;
    use super::super::{LeaseSettings, WriteUnits};
    use super::{
        Access, Arc, DatasetState, DatasetStateReader, Domain, Head, NativeCatalogConfig, Reader,
        replay_state,
    };
    use object_store::{ObjectStore, memory::InMemory, path::Path};
    use parking_lot::Mutex;

    /// A table whose current snapshot holds `a`, `b` and `c`, on a new log.
    async fn compaction_in_place_fixture() -> (Arc<dyn ObjectStore>, Domain, String, String) {
        use cayenne_metastore_actions::{Action, Kind, proto};
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = Domain::create_with_config(
            Arc::clone(&store),
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "",
            None,
        )
        .await
        .expect("create the log");
        let table = uuid::Uuid::now_v7().to_string();
        let snapshot = uuid::Uuid::now_v7().to_string();
        domain
            .commit_actions(vec![
                Action::new(Kind::CreateTable(proto::CreateTable {
                    table_id: table.clone(),
                    name: "t".into(),
                    path: "data".into(),
                    current_snapshot_id: snapshot.clone(),
                    ..proto::CreateTable::default()
                })),
                Action::new(Kind::AddFiles(proto::AddFiles {
                    table_id: table.clone(),
                    snapshot_id: snapshot.clone(),
                    files: ["a", "b", "c"]
                        .into_iter()
                        .map(|name| proto::FileEntry {
                            path: format!("data/{name}.vortex"),
                            rows: 4,
                            size: 100,
                            min_seq: 1,
                            max_seq: 1,
                            ..proto::FileEntry::default()
                        })
                        .collect(),
                    upsert: false,
                })),
            ])
            .await
            .expect("create the table");
        (store, domain, table, snapshot)
    }

    fn position_delete(table: &str, source: &str, inline: bool) -> crate::metadata::DeleteFile {
        let id = uuid::Uuid::now_v7().to_string();
        crate::metadata::DeleteFile {
            delete_file_id: String::new(),
            table_id: table.to_string(),
            source_data_file_path: Some(format!("tables/{table}/data/{source}.vortex")),
            path: format!("data/deletions/delete_{id}.arrow"),
            path_is_relative: false,
            format: if inline {
                cayenne_metastore_actions::proto::INLINE_DELETION_FORMAT
            } else {
                cayenne_metastore_actions::proto::DELETION_OBJECT_FORMAT
            }
            .to_string(),
            delete_count: 1,
            file_size_bytes: 8,
            deletion_type: crate::metadata::DeletionType::PositionBased,
            sequence_number: 2,
            reinsert_sequence: None,
            inline: inline.then(|| crate::metadata::InlineDeletes {
                encoding: crate::metadata::InlineDeletesEncoding::SortedPositions,
                payload: vec![1],
            }),
        }
    }

    fn compaction_output(table: &str, pass: &str) -> crate::metadata::SnapshotFile {
        crate::metadata::SnapshotFile {
            table_id: table.to_string(),
            // Written for the pass; committed under the current snapshot.
            snapshot_id: pass.to_string(),
            file_path: format!("data/{pass}.vortex"),
            row_count: 8,
            file_size_bytes: 150,
            min_sequence: 1,
            max_sequence: 1,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        }
    }

    async fn current_files(domain: &Domain, table: &str) -> Vec<String> {
        let state = domain.read().await.expect("the writer's state");
        let table = &state.state.tables[table];
        table
            .snapshot_manifest(&table.current_snapshot_id)
            .expect("the current snapshot resolves")
            .keys()
            .map(ToString::to_string)
            .collect()
    }

    /// A compaction committed in place and a position delete on one of its
    /// inputs never both land, in either order and with either form of
    /// vector, and the one that loses changes nothing and leaves the log
    /// accepting changes. The log replays as the writer applied it.
    #[tokio::test]
    async fn a_compaction_in_place_and_a_delete_on_its_input_never_both_land() {
        use crate::catalog::{CatalogError, MetadataCatalog};
        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        for inline in [false, true] {
            // The compaction first: the delete on its retired input loses.
            let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
            let output = [compaction_output(&table, "m")];
            // The replace is buffered by the compaction's own scope; the deletes
            // come from other writers' scopes before it publishes.
            crate::catalog::with_deferred_commits(domain.commit_replace_files(
                &table,
                &snapshot,
                &inputs,
                &[],
                output[..].into(),
            ))
            .await
            .expect("buffer the replace");
            let lost = crate::catalog::with_deferred_commits(
                domain.add_delete_files(vec![position_delete(&table, "a", inline)]),
            )
            .await;
            assert!(
                matches!(&lost, Err(CatalogError::ChangeOvertaken { guard, .. })
                    if guard.starts_with("the data file a.vortex that deletion vector")),
                "inline {inline}: {lost:?}"
            );
            crate::catalog::with_deferred_commits(
                domain.add_delete_files(vec![position_delete(&table, "c", inline)]),
            )
            .await
            .expect("a delete on a live file");
            domain.commit_pending().await.expect("publish");
            assert_eq!(
                current_files(&domain, &table).await,
                ["data/c.vortex", "data/m.vortex"]
            );
            let written = domain.read().await.expect("the writer's state");
            assert_eq!(written.state.tables[&table].delete_files.len(), 1);
            let (_, opened) = Reader::open(Arc::clone(&store), Path::from("catalog"))
                .await
                .expect("open the log from storage");
            let replayed = replay_state(opened).expect("replay the log").state;
            assert_eq!(
                replayed, written.state,
                "inline {inline}: replays as written"
            );

            // The delete first: the replace that did not apply it loses, and
            // one that applied it lands.
            let (_, domain, table, snapshot) = compaction_in_place_fixture().await;
            domain
                .add_delete_files(vec![position_delete(&table, "b", inline)])
                .await
                .expect("the delete");
            let output = [compaction_output(&table, "m")];
            let lost = domain
                .commit_replace_files(&table, &snapshot, &inputs, &[], output[..].into())
                .await;
            assert!(
                matches!(&lost, Err(CatalogError::ChangeOvertaken { guard, .. })
                    if guard.ends_with("was added to an input after the compaction read it")),
                "inline {inline}: {lost:?}"
            );
            let message = lost.as_ref().map_err(ToString::to_string).err();
            assert!(
                message.as_deref().is_some_and(|message| message.starts_with(
                    "Failed to change table 't': another change to it landed first, so nothing was changed; retry the change. Cause: deletion vector "
                )),
                "the error names the table and what changed: {message:?}"
            );
            assert_eq!(
                current_files(&domain, &table).await,
                ["data/a.vortex", "data/b.vortex", "data/c.vortex"]
            );
            let applied: Vec<String> = domain.read().await.expect("state").state.tables[&table]
                .delete_files
                .keys()
                .cloned()
                .collect();
            domain
                .commit_replace_files(&table, &snapshot, &inputs, &applied, output[..].into())
                .await
                .expect("a replace that applied the delete");
            let state = domain.read().await.expect("state");
            assert!(state.state.tables[&table].delete_files.is_empty());
            assert!(
                state.state.tables[&table]
                    .retired
                    .contains_key("data/b.vortex"),
                "the input retires"
            );
        }
    }

    /// A change that loses a race inside a scope that already buffered a change
    /// stops the log: the buffered change applies to the state, so answering
    /// that only this one was overtaken would publish the other alone. Here an
    /// append is buffered, then a delete on a file a replace retired loses; the
    /// log stops and storage never holds the append.
    #[tokio::test]
    async fn a_lost_change_in_a_scope_that_buffered_another_stops_the_log() {
        use crate::catalog::{CatalogError, MetadataCatalog};
        use cayenne_metastore_actions::{Action, Kind, proto};
        let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
        let output = [compaction_output(&table, "m")];
        domain
            .commit_replace_files(
                &table,
                &snapshot,
                &["data/a.vortex".to_string(), "data/b.vortex".to_string()],
                &[],
                output[..].into(),
            )
            .await
            .expect("the replace");
        let append = Action::new(Kind::AddFiles(proto::AddFiles {
            table_id: table.clone(),
            snapshot_id: snapshot.clone(),
            files: vec![proto::FileEntry {
                path: "data/d.vortex".to_string(),
                rows: 4,
                size: 100,
                min_seq: 2,
                max_seq: 2,
                ..proto::FileEntry::default()
            }],
            upsert: false,
        }));
        let refused = crate::catalog::with_deferred_commits(async {
            domain
                .commit_actions(vec![append])
                .await
                .expect("buffer the append");
            domain
                .add_delete_files(vec![position_delete(&table, "a", false)])
                .await
        })
        .await;
        assert!(
            matches!(&refused, Err(CatalogError::InvalidOperationNoSource { message })
                if message.contains("stopped accepting changes")
                    && message.contains("the data file a.vortex that deletion vector")),
            "{refused:?}"
        );
        let next = domain
            .add_delete_files(vec![position_delete(&table, "c", false)])
            .await;
        assert!(
            matches!(&next, Err(CatalogError::InvalidOperationNoSource { message })
                if message.contains("see the earlier error")),
            "the log stops: {next:?}"
        );
        let (_, opened) = Reader::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("open the log from storage");
        let replayed = replay_state(opened).expect("replay the log").state;
        let saved = &replayed.tables[&table];
        let files: Vec<String> = saved
            .snapshot_manifest(&saved.current_snapshot_id)
            .expect("the current snapshot resolves")
            .keys()
            .map(ToString::to_string)
            .collect();
        assert_eq!(files, ["data/c.vortex", "data/m.vortex"], "no append saved");
    }

    /// A replace planned before the snapshot was replaced loses, and the log
    /// keeps accepting changes.
    #[tokio::test]
    async fn a_compaction_in_place_after_an_overwrite_loses() {
        use crate::catalog::{CatalogError, MetadataCatalog};
        use cayenne_metastore_actions::{Action, Kind, proto};
        let (_, domain, table, snapshot) = compaction_in_place_fixture().await;
        let next = uuid::Uuid::now_v7().to_string();
        domain
            .commit_actions(vec![Action::new(Kind::SetCurrentSnapshot(
                proto::SetCurrentSnapshot {
                    table_id: table.clone(),
                    snapshot_id: next.clone(),
                    expected_previous: None,
                },
            ))])
            .await
            .expect("overwrite");
        let add_to = |snapshot_id: &str, name: &str| {
            Action::new(Kind::AddFiles(proto::AddFiles {
                table_id: table.clone(),
                snapshot_id: snapshot_id.to_string(),
                files: vec![proto::FileEntry {
                    path: format!("data/{name}.vortex"),
                    rows: 4,
                    size: 100,
                    min_seq: 1,
                    max_seq: 1,
                    ..proto::FileEntry::default()
                }],
                upsert: false,
            }))
        };
        let output = [compaction_output(&table, "m")];
        let lost = domain
            .commit_replace_files(
                &table,
                &snapshot,
                &["data/a.vortex".to_string(), "data/b.vortex".to_string()],
                &[],
                output[..].into(),
            )
            .await;
        assert!(
            matches!(&lost, Err(CatalogError::ChangeOvertaken { .. })),
            "{lost:?}"
        );
        domain
            .commit_actions(vec![add_to(&next, "d")])
            .await
            .expect("the log still accepts changes");
        assert_eq!(current_files(&domain, &table).await, ["data/d.vortex"]);
    }

    /// Only a replace's race guards answer that the change was overtaken: a
    /// replace that breaks any other guard is a defect of the writer's own
    /// checks, so the log stops as for any other refused record, and later
    /// changes are refused until the process restarts.
    #[tokio::test]
    async fn a_compaction_in_place_that_breaks_a_guard_other_than_a_race_stops_the_log() {
        use crate::catalog::{CatalogError, MetadataCatalog};
        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        // An output that names an input, and a replace that names no input.
        let mut names_an_input = compaction_output("", "m");
        names_an_input.file_path = "data/a.vortex".to_string();
        for (inputs, case) in [
            (&inputs[..], "an output is an input"),
            (&[][..], "no input"),
        ] {
            let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
            let mut output = names_an_input.clone();
            output.table_id.clone_from(&table);
            let refused = domain
                .commit_replace_files(&table, &snapshot, inputs, &[], [output][..].into())
                .await;
            assert!(
                matches!(&refused, Err(CatalogError::InvalidOperationNoSource { message })
                    if message.contains("ReplaceFiles")),
                "{case}: {refused:?}"
            );
            let next = domain
                .add_delete_files(vec![position_delete(&table, "c", false)])
                .await;
            assert!(
                matches!(&next, Err(CatalogError::InvalidOperationNoSource { message })
                    if message.contains("see the earlier error")),
                "{case}: the log stops: {next:?}"
            );
            // A stopped log answers no reads either, so what was saved is read
            // back from storage.
            let (_, opened) = Reader::open(Arc::clone(&store), Path::from("catalog"))
                .await
                .expect("open the log from storage");
            let replayed = replay_state(opened).expect("replay the log").state;
            let saved = &replayed.tables[&table];
            let files: Vec<String> = saved
                .snapshot_manifest(&saved.current_snapshot_id)
                .expect("the current snapshot resolves")
                .keys()
                .map(ToString::to_string)
                .collect();
            assert_eq!(
                files,
                ["data/a.vortex", "data/b.vortex", "data/c.vortex"],
                "{case}: nothing changed"
            );
        }
    }

    /// A registration commits only while the dataset is unregistered and its
    /// bookkeeping is exactly what the create moved: not over another
    /// registration, nor past a value changed or a key added since.
    #[tokio::test]
    async fn a_registration_commits_only_over_the_bookkeeping_it_moved() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let registry = Domain::create_with_config(
            Arc::clone(&store),
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "",
            None,
        )
        .await
        .expect("create the registry");
        let entry = ("cayenne:datasets".to_string(), "t".to_string());
        let register = |folder: &str| {
            vec![super::super::position(
                &entry.0,
                &entry.1,
                Some(folder.as_bytes().to_vec()),
            )]
        };
        let kept = (("store/t".to_string(), String::new()), b"1".to_vec());
        registry
            .commit_actions(vec![super::super::position(
                &kept.0.0,
                "",
                Some(kept.1.clone()),
            )])
            .await
            .expect("record the bookkeeping");

        // The bookkeeping moved was read before a key was added: refused.
        assert!(
            !registry
                .register_if_unregistered(&entry, "t", &[], register("mine"))
                .await
                .expect("checked")
        );
        // A value moved that changed since: refused.
        let stale = (kept.0.clone(), b"0".to_vec());
        assert!(
            !registry
                .register_if_unregistered(&entry, "t", &[stale], register("mine"))
                .await
                .expect("checked")
        );
        // Exactly what is kept: registered.
        assert!(
            registry
                .register_if_unregistered(
                    &entry,
                    "t",
                    std::slice::from_ref(&kept),
                    register("mine")
                )
                .await
                .expect("registered")
        );
        // Registered already: refused, and the registered folder stays.
        assert!(
            !registry
                .register_if_unregistered(
                    &entry,
                    "t",
                    std::slice::from_ref(&kept),
                    register("theirs")
                )
                .await
                .expect("checked")
        );
        assert_eq!(
            registry.positions_under(&entry.0).await,
            vec![("t".to_string(), b"mine".to_vec())]
        );
    }

    const KEY: &str = "cdc-checkpoint";
    const REPLICA_VALUE: &[u8] = b"replica-state";
    const LATEST_VALUE: &[u8] = b"log-latest";

    #[tokio::test]
    async fn followed_batch_lag_uses_the_oldest_recorded_commit_time() {
        use object_store::ObjectStoreExt;
        use object_store_occ::headlog::{HeadLog, Outcome, Writer};
        use prost::Message;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = Path::from("catalog");
        let config = NativeCatalogConfig {
            access: Access::Replica,
            ..NativeCatalogConfig::default()
        };
        HeadLog::create(Arc::clone(&store), prefix.clone(), config.log)
            .await
            .expect("create the writer's log");
        let mut writer = Writer::take_over(Arc::clone(&store), prefix.clone(), config.log, 1)
            .await
            .expect("open the writer's log");
        let replica = Domain::open_with_config(
            Arc::clone(&store),
            prefix.clone(),
            config,
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("open the replica before any records have committed");

        for (served, times, oldest, timed_revision) in [
            (0, [0, 1_000], Some(1_000), (1, 1_000)),
            (1, [3_000, 2_000], Some(2_000), (2, 2_000)),
            (2, [0, 0], None, (2, 2_000)),
        ] {
            for committed_unix_ms in times {
                let commit = writer.state().head.commit + 1;
                let record = super::Record {
                    committed_unix_ms,
                    actions: vec![super::super::position(
                        KEY,
                        "",
                        Some(commit.to_be_bytes().to_vec()),
                    )],
                };
                let attempt = writer
                    .prepare_group(vec![record.encode_to_vec().into()])
                    .await
                    .expect("prepare the record with its supplied time");
                assert_eq!(
                    writer.commit(&attempt).await.expect("publish the record"),
                    Outcome::Accepted { commit }
                );
            }
            let published = store
                .head(&prefix.clone().join("head"))
                .await
                .expect("read the head's publication time");
            let published_ms =
                u64::try_from(published.last_modified.timestamp_millis()).expect("positive time");
            let mut inner = replica.inner.take().await;
            let followed = inner.follow(served).await.expect("follow both records");
            assert_eq!(
                followed,
                crate::catalog::FollowedCommits {
                    revision: served + 1,
                    oldest_unserved_ms: oldest.or(Some(published_ms)),
                    timed_revision: Some(timed_revision),
                }
            );
            assert_eq!(
                value(inner.readers_state()),
                Some(writer.state().head.commit.to_be_bytes().to_vec())
            );
        }
    }

    /// The commit the log's head names, read from storage: an oracle that
    /// shares nothing with the state's own stamp.
    async fn head_commit(store: &Arc<dyn ObjectStore>, prefix: &Path) -> u64 {
        Reader::open(Arc::clone(store), prefix.clone())
            .await
            .expect("open the log from storage")
            .0
            .state()
            .head
            .commit
    }

    /// The state a writer serves carries the commit of the last record it
    /// holds, and each table's retired set the commit that last changed it: a
    /// commit that retires nothing leaves that commit where it is. The reads
    /// that release cached files return it with the retired keys, and a replay
    /// of the log rebuilds both.
    #[tokio::test]
    async fn the_served_state_carries_its_commit_and_when_its_retired_set_changed() {
        use crate::catalog::MetadataCatalog;
        let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
        let prefix = Path::from("catalog");
        let created = head_commit(&store, &prefix).await;
        let served = domain.read().await.expect("the writer's state");
        assert_eq!(served.commit, created, "the table's creation is served");
        assert_eq!(served.retired_changed_at(&table), created);

        domain
            .commit_actions(vec![super::super::position(KEY, "", Some(vec![1]))])
            .await
            .expect("a commit that retires nothing");
        let positioned = head_commit(&store, &prefix).await;
        assert_eq!(positioned, created + 1, "premise: one commit");
        let served = domain.read().await.expect("the writer's state");
        assert_eq!(served.commit, positioned);
        assert_eq!(
            served.retired_changed_at(&table),
            created,
            "a commit that retires nothing leaves when the retired set changed"
        );

        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        let output = [compaction_output(&table, "m")];
        domain
            .commit_replace_files(&table, &snapshot, &inputs, &[], output[..].into())
            .await
            .expect("compact in place");
        let compacted = head_commit(&store, &prefix).await;
        assert_eq!(compacted, positioned + 1, "premise: one commit");
        let served = domain.read().await.expect("the writer's state");
        assert_eq!(served.commit, compacted);
        assert_eq!(served.retired_changed_at(&table), compacted);

        domain
            .commit_actions(vec![super::super::position(KEY, "", Some(vec![2]))])
            .await
            .expect("a later commit that retires nothing");
        let later = head_commit(&store, &prefix).await;
        assert_eq!(later, compacted + 1, "premise: one commit");
        let served = domain.read().await.expect("the writer's state");
        assert_eq!(served.commit, later);
        let retired = (inputs.to_vec(), compacted);
        assert_eq!(
            domain.retired_files_at(&table).await.expect("read"),
            Some(retired.clone()),
            "the retired keys come with the commit that retired them, not the head's"
        );
        assert_eq!(
            domain.retired_files_to_release(&table).await.expect("read"),
            Some(retired)
        );
        assert_eq!(
            MetadataCatalog::retired_files(&domain, &table)
                .await
                .expect("read"),
            Some(inputs.to_vec())
        );

        let replayed = replayed_from(&store).await;
        assert_eq!(replayed.commit, later, "a replay holds every record");
        assert_eq!(
            replayed.retired_changed.get(&table),
            Some(&compacted),
            "a replay finds the commit that last changed the retired set"
        );
    }

    /// A commit whose response is lost, and whose resolving read fails too, is
    /// resolved from the head as accepted: the served state carries that one
    /// commit, the head's, not a second one for the resolution.
    #[tokio::test]
    async fn a_commit_resolved_as_accepted_after_an_unknown_outcome_serves_its_commit() {
        use object_store_sim::{
            Op,
            fault::{Fault, FaultStore},
        };
        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let prefix = Path::from("catalog");
        let domain = Domain::create_with_config(
            Arc::clone(&store),
            prefix.clone(),
            NativeCatalogConfig::default(),
            false,
            None,
            "",
            None,
        )
        .await
        .expect("create the log");
        domain
            .commit_actions(vec![super::super::position(KEY, "", Some(vec![1]))])
            .await
            .expect("first commit");
        let before = head_commit(&store, &prefix).await;
        assert_eq!(domain.read().await.expect("state").commit, before);

        let is_head = |path: &Path| path.as_ref() == "catalog/head";
        faults.arm(Op::Cas, is_head, Fault::DropResponse);
        faults.arm(Op::Get, is_head, Fault::Fail);
        domain
            .commit_actions(vec![super::super::position(KEY, "", Some(vec![2]))])
            .await
            .expect("the unknown outcome resolves as accepted");
        let head = head_commit(&store, &prefix).await;
        assert_eq!(head, before + 1, "premise: the commit landed once");
        let served = domain.read().await.expect("state");
        assert_eq!(served.commit, head);
        assert_eq!(value(&served), Some(vec![2]));
    }

    /// A listing is stamped with the commit of the state its files were read
    /// from, even when a commit retiring some of them lands between reading
    /// the files and stamping them: stamped at that commit, the listing would
    /// name files retired at its own stamp, and hold no release of them.
    #[tokio::test]
    async fn a_listing_is_stamped_from_the_state_its_files_were_read_from() {
        use crate::catalog::MetadataCatalog;
        let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
        let domain = Arc::new(domain);
        let prefix = Path::from("catalog");
        let before = head_commit(&store, &prefix).await;
        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        *domain.inner.after_listing_read.lock() = Some({
            let (domain, table, snapshot, inputs) = (
                Arc::clone(&domain),
                table.clone(),
                snapshot.clone(),
                inputs.clone(),
            );
            Box::pin(async move {
                let output = [compaction_output(&table, "m")];
                domain
                    .commit_replace_files(&table, &snapshot, &inputs, &[], output[..].into())
                    .await
                    .expect("compact in place between the read and the stamp");
            })
        });
        let (files, _, listed_at) = domain
            .snapshot_listing(&table, &snapshot, false)
            .await
            .expect("list the snapshot");
        assert!(
            domain.inner.after_listing_read.lock().is_none(),
            "premise: the commit landed between the read and the stamp"
        );
        let compacted = head_commit(&store, &prefix).await;
        assert_eq!(compacted, before + 1, "premise: one commit");
        let files = files.expect("the state keeps the snapshot");
        let mut listed: Vec<_> = files.iter().map(|file| file.file_path.clone()).collect();
        listed.sort_unstable();
        assert_eq!(
            listed,
            ["data/a.vortex", "data/b.vortex", "data/c.vortex"],
            "premise: the files were read before the compaction"
        );
        let (retired, boundary) = domain
            .retired_files_at(&table)
            .await
            .expect("read")
            .expect("the committed retirement");
        assert_eq!((retired, boundary), (inputs.to_vec(), compacted));
        assert_eq!(
            listed_at,
            Some(before),
            "the listing is stamped from the state it was read from, below the commit that \
             retired its inputs, so it holds their release"
        );
    }

    /// A takeover that commits nothing moves only the head's lease, so the
    /// state it replays serves the same commit.
    #[tokio::test]
    async fn a_takeover_with_no_commit_keeps_the_served_commit() {
        let (store, domain, _table, _snapshot) = compaction_in_place_fixture().await;
        let prefix = Path::from("catalog");
        let head = head_commit(&store, &prefix).await;
        assert_eq!(
            domain.read().await.expect("the writer's state").commit,
            head
        );
        let lease = Reader::open(Arc::clone(&store), prefix.clone())
            .await
            .expect("open the log from storage")
            .0
            .state()
            .head
            .lease;
        domain
            .take_over_at(lease + 1, false)
            .await
            .expect("take the log over again");
        assert_eq!(
            head_commit(&store, &prefix).await,
            head,
            "premise: the takeover committed nothing"
        );
        assert_eq!(
            domain.read().await.expect("the writer's state").commit,
            head
        );
    }

    /// A writer fenced by another that committed reads the log back, and
    /// serves the commit of the last record it read, not the one it served
    /// before.
    #[tokio::test]
    async fn a_reload_serves_the_commit_of_the_last_record_it_read() {
        use object_store_occ::headlog::{Outcome, Writer};
        use prost::Message;
        let (store, domain, _table, _snapshot) = compaction_in_place_fixture().await;
        let prefix = Path::from("catalog");
        let served = domain.read().await.expect("the writer's state").commit;
        let config = NativeCatalogConfig::default();
        let lease = Reader::open(Arc::clone(&store), prefix.clone())
            .await
            .expect("open the log from storage")
            .0
            .state()
            .head
            .lease;
        let mut other =
            Writer::take_over(Arc::clone(&store), prefix.clone(), config.log, lease + 1)
                .await
                .expect("another writer takes the log over");
        for value in 0..2_u8 {
            let commit = other.state().head.commit + 1;
            let record = super::Record {
                committed_unix_ms: 1_000,
                actions: vec![super::super::position(KEY, "", Some(vec![value]))],
            };
            let attempt = other
                .prepare_group(vec![record.encode_to_vec().into()])
                .await
                .expect("prepare the record");
            assert_eq!(
                other.commit(&attempt).await.expect("publish the record"),
                Outcome::Accepted { commit }
            );
        }
        let head = head_commit(&store, &prefix).await;
        assert_eq!(
            head,
            served + 2,
            "premise: the other writer committed twice"
        );

        let mut inner = domain.inner.take().await;
        inner
            .reload_committed("fenced by another writer".to_string())
            .await
            .expect("read the log back");
        assert_eq!(
            inner.readers_state().commit,
            head,
            "a reload serves the commit of the last record it read"
        );
    }

    /// Changes buffered together commit as one record: a compaction in place
    /// behind a delete on another file. The retired set changed at the commit
    /// that carried both, which is the head's, and a state read at it lists
    /// none of the retired inputs, so it holds no release of them. While the
    /// change is buffered, no retired keys are read for a release, and readers
    /// keep the commit of the state the buffer was built on.
    #[tokio::test]
    async fn a_joined_commit_changes_the_retired_set_at_the_commit_that_carried_it() {
        use crate::catalog::MetadataCatalog;
        let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
        let prefix = Path::from("catalog");
        let before = head_commit(&store, &prefix).await;
        crate::catalog::with_deferred_commits(
            domain.add_delete_files(vec![position_delete(&table, "c", false)]),
        )
        .await
        .expect("buffer a delete on a file the compaction keeps");
        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        let output = [compaction_output(&table, "m")];
        crate::catalog::with_deferred_commits(domain.commit_replace_files(
            &table,
            &snapshot,
            &inputs,
            &[],
            output[..].into(),
        ))
        .await
        .expect("buffer the replace behind the delete");
        assert_eq!(
            domain.retired_files_at(&table).await.expect("read"),
            None,
            "nothing buffered is read for a release"
        );
        assert_eq!(
            domain.read().await.expect("the writer's state").commit,
            before,
            "a buffered state keeps the commit it was built on"
        );

        domain.commit_pending().await.expect("publish both");
        let carried = head_commit(&store, &prefix).await;
        assert_eq!(
            carried,
            before + 1,
            "premise: one commit carried both changes"
        );
        let (retired, boundary) = domain
            .retired_files_at(&table)
            .await
            .expect("read")
            .expect("the committed retirement");
        assert_eq!(retired, inputs.to_vec());
        assert_eq!(boundary, carried);
        let served = domain.read().await.expect("the writer's state");
        assert!(
            served.commit >= boundary,
            "a listing read now does not hold the release"
        );
        assert_eq!(
            current_files(&domain, &table).await,
            ["data/c.vortex", "data/m.vortex"],
            "and lists none of the retired inputs"
        );
    }

    /// Commits land while a one-change scope holds a change that retires files,
    /// between the reads the scope makes of it. Each lands on the state without
    /// the held change: readers are served its commit and no retired file. The
    /// scope's view carries the commit and retired-set commit of the state it
    /// was made from, which stays at an earlier commit while a change of the
    /// scope's table is buffered. The held change, once committed, changes the
    /// retired set at the commit that carried it.
    #[tokio::test]
    async fn commits_beside_a_held_change_keep_the_served_commit_and_retired_sets() {
        use crate::catalog::MetadataCatalog;
        const COMMITS: u8 = 20;
        /// The scope buffers a sequence reservation after this many commits.
        const RESERVED_AFTER: u8 = 10;
        let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
        let prefix = Path::from("catalog");
        let created = head_commit(&store, &prefix).await;
        let revision = domain
            .table_change_revision(&table)
            .await
            .expect("the object-native catalog holds changes back");
        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        let output = [compaction_output(&table, "m")];
        let retired = |reader: &DatasetStateReader| reader.state.tables[&table].retired.len();
        let check = |lease: &super::super::Inner, n: u8| {
            let (view, served) = (&lease.reader, lease.readers_state());
            let base = lease
                .held_base
                .as_ref()
                .expect("the scope is served a view");
            assert_eq!(
                (retired(view), retired(base), retired(served)),
                (2, 0, 0),
                "commit {n}"
            );
            assert_eq!(
                (served.commit, served.retired_changed_at(&table)),
                (created + u64::from(n), created),
                "the state readers are served, commit {n}"
            );
            assert_eq!(
                (base.commit, base.retired_changed_at(&table)),
                (created + u64::from(n.min(RESERVED_AFTER)), created),
                "the state the view is made from, commit {n}"
            );
            assert_eq!(
                (view.commit, view.retired_changed_at(&table)),
                (base.commit, created),
                "the scope's view, commit {n}"
            );
        };
        let (commit_next, mut commits_due) = tokio::sync::mpsc::unbounded_channel::<u8>();
        let (landed, mut commits_landed) = tokio::sync::mpsc::unbounded_channel::<()>();
        let scope = crate::catalog::with_one_change_commits(async {
            domain
                .commit_replace_files(&table, &snapshot, &inputs, &[], output[..].into())
                .await
                .expect("hold the replace");
            for n in 0..=COMMITS {
                let lease = domain.inner.take().await;
                check(&lease, n);
                drop(lease);
                if n == RESERVED_AFTER {
                    domain
                        .reserve_sequence_numbers(&table, 1)
                        .await
                        .expect("reserve inside the scope");
                    let lease = domain.inner.take().await;
                    assert!(!lease.pending.is_empty(), "premise: it is buffered");
                    check(&lease, n);
                }
                if n < COMMITS {
                    commit_next.send(n).expect("ask for a commit");
                    commits_landed.recv().await.expect("the commit landed");
                }
            }
            drop(commit_next);
        });
        let beside = async {
            while let Some(n) = commits_due.recv().await {
                domain
                    .commit_actions(vec![super::super::position(KEY, "", Some(vec![n]))])
                    .await
                    .expect("a commit beside the held change");
                let served = domain.read().await.expect("the writer's state");
                assert_eq!(served.commit, head_commit(&store, &prefix).await);
                assert_eq!(served.retired_changed_at(&table), created);
                assert_eq!(retired(&served), 0, "no held change is served");
                landed.send(()).expect("the scope waits");
            }
        };
        let (((), after, held), ()) = tokio::join!(scope, beside);
        assert!(
            after
                .commit_held(&domain, &table, revision, &held)
                .await
                .expect("commit the held change"),
            "nothing else changed the table"
        );

        let carried = head_commit(&store, &prefix).await;
        assert_eq!(carried, created + u64::from(COMMITS) + 1, "premise");
        assert_eq!(domain.read().await.expect("read").commit, carried);
        assert_eq!(
            domain.retired_files_at(&table).await.expect("read"),
            Some((inputs.to_vec(), carried))
        );
        assert_eq!(
            current_files(&domain, &table).await,
            ["data/c.vortex", "data/m.vortex"]
        );
        let replayed = replayed_from(&store).await;
        assert_eq!(replayed.commit, carried);
        assert_eq!(replayed.retired_changed.get(&table), Some(&carried));
    }

    /// A forget of retired files defers while a change to the table is
    /// buffered, so it never joins a record that changes a snapshot it would
    /// forget; once the change commits alone, the forget commits.
    #[tokio::test]
    async fn a_forget_of_retired_files_defers_while_a_change_to_the_table_is_buffered() {
        use crate::catalog::MetadataCatalog;
        let (store, domain, table, snapshot) = compaction_in_place_fixture().await;
        let prefix = Path::from("catalog");
        let inputs = ["data/a.vortex".to_string(), "data/b.vortex".to_string()];
        let output = [compaction_output(&table, "m")];
        domain
            .commit_replace_files(&table, &snapshot, &inputs, &[], output[..].into())
            .await
            .expect("commit the replace");
        crate::catalog::with_deferred_commits(
            domain.add_delete_files(vec![position_delete(&table, "c", false)]),
        )
        .await
        .expect("buffer a delete on a file the compaction keeps");
        let before = head_commit(&store, &prefix).await;

        let forgot = domain
            .forget_retired_files(&table, &inputs[..1])
            .await
            .expect("forget");
        assert!(!forgot, "the forget defers while a change is buffered");
        assert_eq!(
            head_commit(&store, &prefix).await,
            before,
            "and commits nothing"
        );

        domain.commit_pending().await.expect("publish the delete");
        assert_eq!(
            head_commit(&store, &prefix).await,
            before + 1,
            "premise: the delete committed"
        );
        let (retired, _) = domain
            .retired_files_at(&table)
            .await
            .expect("read")
            .expect("the committed retirement");
        assert_eq!(retired, inputs.to_vec(), "the delete committed alone");
        assert!(
            domain
                .forget_retired_files(&table, &inputs[..1])
                .await
                .expect("forget"),
            "with nothing buffered, the forget commits"
        );
        let (retired, _) = domain
            .retired_files_at(&table)
            .await
            .expect("read")
            .expect("the committed retirement");
        assert_eq!(retired, ["data/b.vortex"]);
    }

    /// A replica that follows several commits in one poll serves the commit of
    /// the last, though its revision moves by one, and the commit at which a
    /// table's retired set last changed among them.
    #[tokio::test]
    async fn a_replica_serves_the_commit_of_the_last_entry_it_followed() {
        use cayenne_metastore_actions::{Action, Kind, proto};
        use object_store_occ::headlog::{HeadLog, Outcome, Writer};
        use prost::Message;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = Path::from("catalog");
        let config = NativeCatalogConfig {
            access: Access::Replica,
            ..NativeCatalogConfig::default()
        };
        HeadLog::create(Arc::clone(&store), prefix.clone(), config.log)
            .await
            .expect("create the writer's log");
        let mut writer = Writer::take_over(Arc::clone(&store), prefix.clone(), config.log, 1)
            .await
            .expect("open the writer's log");
        let replica = Domain::open_with_config(
            Arc::clone(&store),
            prefix.clone(),
            config,
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("open the replica");
        let mut commit_one = async |actions: Vec<Action>| {
            let commit = writer.state().head.commit + 1;
            let record = super::Record {
                committed_unix_ms: 1_000,
                actions,
            };
            let attempt = writer
                .prepare_group(vec![record.encode_to_vec().into()])
                .await
                .expect("prepare the record");
            assert_eq!(
                writer.commit(&attempt).await.expect("publish the record"),
                Outcome::Accepted { commit }
            );
            commit
        };
        let table = "t";
        let created = commit_one(vec![Action::new(Kind::CreateTable(proto::CreateTable {
            table_id: table.into(),
            name: "t".into(),
            path: "data".into(),
            current_snapshot_id: "s0".into(),
            ..proto::CreateTable::default()
        }))])
        .await;
        let retired_at = commit_one(vec![crate::metastore::actions::retire_files(
            table,
            &[("data/gone.vortex".to_string(), 1)],
        )])
        .await;
        let mut last = 0;
        for value in 0..3_u8 {
            last = commit_one(vec![super::super::position(KEY, "", Some(vec![value]))]).await;
        }
        assert_eq!(last, created + 4, "premise: five commits");
        assert_eq!(head_commit(&store, &prefix).await, last);

        let mut inner = replica.inner.take().await;
        let followed = inner
            .follow(0)
            .await
            .expect("follow every commit in one poll");
        assert_eq!(
            followed.revision, 1,
            "premise: one poll moves the revision once"
        );
        assert_eq!(
            inner.readers_state().commit,
            last,
            "the replica serves the commit of the last entry it followed"
        );
        assert_eq!(inner.readers_state().retired_changed_at(table), retired_at);
    }

    fn leased_config(identity: &'static str) -> NativeCatalogConfig {
        NativeCatalogConfig {
            access: Access::Leased(LeaseSettings {
                duration: std::time::Duration::from_secs(60),
                identity: Some(identity),
                process: None,
            }),
            ..NativeCatalogConfig::default()
        }
    }

    fn value(reader: &DatasetStateReader) -> Option<Vec<u8>> {
        reader
            .state
            .positions
            .get(&(KEY.to_string(), String::new()))
            .cloned()
    }

    #[tokio::test]
    async fn deferred_updates_reuse_the_buffer_in_order() {
        use crate::catalog::MetadataCatalog;
        let domain = Domain::create_with_config(
            Arc::new(InMemory::new()),
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "orders",
            None,
        )
        .await
        .expect("create the log");
        crate::catalog::with_deferred_commits(async {
            domain.set_sidecar_value(KEY, Some(vec![1])).await?;
            let storage = {
                let mut inner = domain.inner.take().await;
                let buffer = &mut inner.pending[0];
                buffer.actions.reserve(3);
                buffer.ids.reserve(3);
                (buffer.actions.as_ptr().addr(), buffer.ids.as_ptr().addr())
            };
            for n in 2..=4 {
                domain.set_sidecar_value(KEY, Some(vec![n])).await?;
                let inner = domain.inner.take().await;
                let buffer = &inner.pending[0];
                assert_eq!(
                    (buffer.actions.as_ptr().addr(), buffer.ids.as_ptr().addr()),
                    storage,
                    "appending within capacity must not copy the group"
                );
            }
            let expected: Vec<_> = (1..=4)
                .map(|n| super::super::position(KEY, "", Some(vec![n])))
                .collect();
            assert_eq!(domain.inner.take().await.pending[0].actions, expected);
            domain.commit_pending().await
        })
        .await
        .expect("commit the group");
        let reader = domain.inner.published().expect("committed state");
        assert_eq!(value(&reader), Some(vec![4]));
    }

    /// A panic while a group commit returns the head writer, after its
    /// outcome is recorded, ends the writer's lending all the same: a write
    /// that needs the writer still commits.
    #[tokio::test]
    async fn a_panic_while_a_commit_returns_the_writer_does_not_stall_the_log() {
        use crate::catalog::MetadataCatalog;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = Domain::create_with_config(
            store,
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "orders",
            None,
        )
        .await
        .expect("create the log");
        *domain.inner.in_commit_return.lock() = Some(Box::new(|_| {
            panic!("injected: a panic while the commit returns the writer");
        }));
        let flushed = crate::catalog::with_deferred_commits(async {
            domain.set_sidecar_value(KEY, Some(b"1".to_vec())).await?;
            domain.commit_pending().await
        })
        .await;
        assert!(
            flushed.is_err(),
            "the commit's task panicked, so its caller is told: {flushed:?}"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            domain.set_sidecar_value(KEY, Some(b"2".to_vec())),
        )
        .await
        .expect("a write that needs the head writer is not left waiting for it")
        .expect("the write commits");
        let reader = domain
            .inner
            .published()
            .expect("the log publishes its state");
        assert_eq!(value(&reader), Some(b"2".to_vec()));
    }

    /// A commit whose task has returned the state, but has not ended yet,
    /// does not end the lending of the commit that starts next: a write that
    /// needs the head writer waits for that commit instead of being refused.
    #[tokio::test(start_paused = true)]
    async fn a_finished_commit_does_not_end_the_next_commits_lending() {
        use crate::catalog::MetadataCatalog;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        // On the paused clock a commit stays in flight until every task waits.
        let store = ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_put_per_call: std::time::Duration::from_secs(1),
                ..ThrottleConfig::default()
            },
        );
        let domain = Arc::new(
            Domain::create_with_config(
                Arc::new(store),
                Path::from("catalog"),
                NativeCatalogConfig::default(),
                false,
                None,
                "orders",
                None,
            )
            .await
            .expect("create the log"),
        );
        let returned = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        *domain.inner.after_commit_return.lock() = Some({
            let (returned, resume) = (Arc::clone(&returned), Arc::clone(&resume));
            Box::pin(async move {
                returned.notify_one();
                resume.notified().await;
            })
        });
        let grouped = |key: &'static str| {
            let domain = Arc::clone(&domain);
            tokio::spawn(crate::catalog::with_deferred_commits(async move {
                domain.set_sidecar_value(key, Some(b"1".to_vec())).await?;
                domain.commit_pending().await
            }))
        };
        let in_flight = || {
            domain
                .inner
                .inner
                .lock()
                .as_ref()
                .is_some_and(|inner| inner.in_flight.is_some())
        };

        let first = grouped("first");
        returned.notified().await;
        let second = grouped("second");
        while !in_flight() {
            tokio::task::yield_now().await;
        }
        resume.notify_one();
        first
            .await
            .expect("the first write runs")
            .expect("the first write commits");
        assert!(in_flight(), "the second commit is still in flight");

        domain
            .set_sidecar_value(KEY, Some(b"1".to_vec()))
            .await
            .expect("a write that needs the head writer waits for the commit in flight");
        second
            .await
            .expect("the second write runs")
            .expect("the second write commits");
    }

    /// The two instances' write units, kept alive while the test runs: a unit
    /// whose instance shut down takes nothing over.
    struct Instances {
        replica: Arc<Domain>,
        _units: [Arc<Units>; 2],
        _writer: Arc<Domain>,
    }

    fn units(store: &Arc<dyn ObjectStore>, identity: &'static str) -> Arc<Units> {
        Units::new(
            Arc::clone(store),
            Path::from("leases"),
            LeaseSettings {
                duration: std::time::Duration::from_secs(60),
                identity: Some(identity),
                process: None,
            },
            WriteUnits::default(),
            Arc::from("s3://bucket/state"),
        )
    }

    /// A replica whose writer handed its lease back after committing
    /// [`LATEST_VALUE`], while the replica still publishes [`REPLICA_VALUE`].
    async fn replica_ready_to_take_over() -> Instances {
        replica_ready_to_take_over_on(Arc::new(InMemory::new())).await
    }

    /// [`replica_ready_to_take_over`], with its log and leases in `store`.
    async fn replica_ready_to_take_over_on(store: Arc<dyn ObjectStore>) -> Instances {
        let prefix = Path::from("catalog");
        let writer_units = units(&store, "writer");
        let replica_units = units(&store, "replica");
        let writer = Arc::new(
            Domain::create_with_config(
                Arc::clone(&store),
                prefix.clone(),
                leased_config("writer"),
                true,
                None,
                "orders",
                Some(&writer_units),
            )
            .await
            .expect("create writer"),
        );
        writer.join_unit().await;
        writer
            .set_sidecar_value(KEY, Some(REPLICA_VALUE.to_vec()))
            .await
            .expect("record the state the replica opens");

        let replica = Arc::new(
            Domain::open_with_config(
                store,
                prefix,
                leased_config("replica"),
                true,
                None,
                "orders",
                Some(&replica_units),
            )
            .await
            .expect("open replica"),
        );
        replica.join_unit().await;
        assert_eq!(
            value(&replica.read().await.expect("publish replica state")),
            Some(REPLICA_VALUE.to_vec())
        );

        writer
            .set_sidecar_value(KEY, Some(LATEST_VALUE.to_vec()))
            .await
            .expect("advance the writer state");
        writer
            .unit
            .as_ref()
            .expect("a leased log has a unit")
            .hand_over(super::Handoff::Transfer(None))
            .await;
        Instances {
            replica,
            _units: [writer_units, replica_units],
            _writer: writer,
        }
    }

    /// Renew the replica's unit lease, which the writer handed back, so the
    /// replica takes every member over.
    async fn take_over(replica: &Domain) {
        replica
            .unit
            .as_ref()
            .expect("a leased log has a unit")
            .keep()
            .await;
    }

    /// A log of two-record batches, for the tests of what a commit folds.
    async fn two_record_batches(
        store: &Arc<dyn ObjectStore>,
        checkpoint_after_batches: usize,
        max_listed_batches: usize,
    ) -> Arc<Domain> {
        Arc::new(
            Domain::create_with_config(
                Arc::clone(store),
                Path::from("catalog"),
                NativeCatalogConfig {
                    log: object_store_occ::headlog::HeadLogConfig {
                        batch_max_records: 2,
                        max_listed_batches,
                        ..object_store_occ::headlog::HeadLogConfig::default()
                    },
                    checkpoint_after_batches,
                    ..NativeCatalogConfig::default()
                },
                false,
                None,
                "",
                None,
            )
            .await
            .expect("create the log"),
        )
    }

    /// Commit `value` under [`KEY`], then check what the commit left to fold:
    /// exactly the records after the newest sealed batch, with the floor state
    /// holding the value the last record of that batch wrote. `written` maps
    /// each commit to its value, and gains this one. Returns the head's floor
    /// and how many batches it lists.
    async fn commit_and_check_the_fold(
        domain: &Arc<Domain>,
        value: u8,
        written: &mut std::collections::BTreeMap<u64, Vec<u8>>,
    ) -> (u64, usize) {
        domain
            .set_sidecar_value(KEY, Some(vec![value]))
            .await
            .expect("commit a record");
        let inner = domain.inner.take().await;
        let Head::Writer(writer) = &inner.head else {
            panic!("the log's creator writes it");
        };
        let head = &writer.state().head;
        written.insert(head.commit, vec![value]);
        let folded_through = head.batches.last().copied().unwrap_or(head.floor);
        let waiting: Vec<u64> = inner.since_floor.iter().map(|(at, _)| *at).collect();
        assert_eq!(
            waiting,
            (folded_through + 1..=head.commit).collect::<Vec<_>>(),
            "after value {value}: the records still to fold, with batches ending at {:?}",
            head.batches
        );
        assert_eq!(
            inner
                .floor_state
                .positions
                .get(&(KEY.to_string(), String::new())),
            written
                .range(..=folded_through)
                .next_back()
                .map(|(_, value)| value),
            "after value {value}: the floor state holds the records through commit {folded_through}"
        );
        (head.floor, head.batches.len())
    }

    /// The records of each sealed batch are folded into the checkpoint's state
    /// when the batch seals, also while no checkpoint is due. A commit then
    /// folds one batch of records, not every batch since the last checkpoint,
    /// and no record is held in memory until the next one.
    #[tokio::test]
    async fn each_sealed_batch_is_folded_whether_or_not_a_checkpoint_is_due() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // No checkpoint comes due within the test.
        let domain = two_record_batches(&store, usize::MAX, 1024).await;
        let mut written = std::collections::BTreeMap::new();
        let mut sealed_batches = 0;
        for value in 0..24 {
            let (floor, batches) = commit_and_check_the_fold(&domain, value, &mut written).await;
            assert_eq!(floor, 0, "no checkpoint was recorded");
            sealed_batches = batches;
        }
        assert!(
            sealed_batches >= 8,
            "the records sealed batches: {sealed_batches}"
        );
    }

    /// Batches that seal while a checkpoint uploads are folded as they seal
    /// too, and the checkpoint that upload publishes, with the ones after it,
    /// reopens to the state the writer holds.
    #[tokio::test]
    async fn sealed_batches_are_folded_while_a_checkpoint_uploads() {
        use object_store_sim::{
            Op,
            fault::{Fault, FaultStore},
        };

        let requests = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&requests) as Arc<dyn ObjectStore>;
        let domain = two_record_batches(&store, 1, 1024).await;
        requests.arm(
            Op::Create,
            |path| path.as_ref().contains("/checkpoints/"),
            Fault::Hold,
        );
        let mut written = std::collections::BTreeMap::new();
        let mut next = 0;
        // The first checkpoint's upload holds at its object, which carries its
        // pages.
        let held = loop {
            commit_and_check_the_fold(&domain, next, &mut written).await;
            next += 1;
            assert!(next < 16, "no checkpoint upload reached its object");
            if domain.inner.take().await.checkpoint_upload.is_some() {
                break tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    requests.wait_held(None),
                )
                .await
                .expect("the checkpoint upload reaches its object");
            }
        };
        let batches_when_held = {
            let inner = domain.inner.take().await;
            assert!(inner.checkpoint_upload.is_some(), "the upload is in flight");
            let Head::Writer(writer) = &inner.head else {
                panic!("the log's creator writes it");
            };
            writer.state().head.batches.len()
        };
        for _ in 0..12 {
            let (floor, _) = commit_and_check_the_fold(&domain, next, &mut written).await;
            next += 1;
            assert_eq!(floor, 0, "the held checkpoint publishes no floor");
        }
        let batches_folded_during_the_upload = {
            let inner = domain.inner.take().await;
            let Head::Writer(writer) = &inner.head else {
                panic!("the log's creator writes it");
            };
            writer.state().head.batches.len() - batches_when_held
        };
        assert!(
            batches_folded_during_the_upload >= 4,
            "batches sealed while the upload was held: {batches_folded_during_the_upload}"
        );

        requests.deliver(held).await.expect("the checkpoint lands");
        requests.respond(held).expect("release its response");
        let mut floor = 0;
        for _ in 0..12 {
            (floor, _) = commit_and_check_the_fold(&domain, next, &mut written).await;
            next += 1;
            // The upload's task finishes between commits.
            tokio::task::yield_now().await;
        }
        assert!(floor > 0, "a checkpoint published its floor");

        let last = written.values().next_back().cloned();
        assert_eq!(
            value(&domain.read().await.expect("the writer's state")),
            last
        );
        let (reader, opened) = Reader::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("open the log from storage");
        let floor = reader.state().head.floor;
        assert!(floor > 0, "the log opens from a checkpoint");
        let replayed = replay_state(opened).expect("replay the log");
        // Each commit wrote its own value, so the checkpoint's root alone
        // shows which commit's state it encodes.
        assert_eq!(
            replayed
                .floor_state
                .positions
                .get(&(KEY.to_string(), String::new())),
            written.get(&floor),
            "the checkpoint at commit {floor} holds the state that commit left"
        );
        assert_eq!(
            replayed
                .state
                .positions
                .get(&(KEY.to_string(), String::new()))
                .cloned(),
            last,
            "the checkpoint and the records after it replay to the writer's state"
        );
    }

    /// A counter stored at a length this build does not write is refused when it
    /// is advanced, as when it is read, and stays as it was.
    #[tokio::test]
    async fn a_counter_of_unknown_length_is_not_overwritten() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = two_record_batches(&store, usize::MAX, 1024).await;
        let later = 7_i128.to_be_bytes().to_vec();
        domain
            .commit_actions(vec![super::super::position(
                KEY,
                "slice",
                Some(later.clone()),
            )])
            .await
            .expect("store the counter");
        domain
            .sidecar_counter(KEY, "slice")
            .await
            .expect_err("reading it is refused");

        let advanced = domain
            .set_sidecar_value_and_counters(
                KEY,
                super::ValueChange::Keep,
                &[("slice".to_string(), 8)],
            )
            .await;
        let reader = domain.read().await.expect("the state");
        let stored = reader
            .state
            .positions
            .get(&(KEY.to_string(), "slice".to_string()));
        assert_eq!(stored, Some(&later), "the counter stays as it was");
        advanced.expect_err("advancing it is refused");
    }

    /// A log whose head can list fewer batches than the default cadence waits
    /// for still checkpoints before its batch index fills.
    #[tokio::test]
    async fn a_small_batch_index_checkpoints_before_it_fills() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let default_cadence = NativeCatalogConfig::default().checkpoint_after_batches;
        assert!(default_cadence > 4, "the cadence exceeds the index below");
        let domain = two_record_batches(&store, default_cadence, 4).await;
        let mut written = std::collections::BTreeMap::new();
        let mut floor = 0;
        for value in 0..40 {
            (floor, _) = commit_and_check_the_fold(&domain, value, &mut written).await;
            tokio::task::yield_now().await;
        }
        assert!(floor > 0, "a checkpoint published its floor");
    }

    /// Buffered commits publish joined into one record, whose steps run once
    /// around it: a later commit carried against the state an earlier one left
    /// could replay otherwise than the writer applied it. Here the first
    /// record revives a replaced snapshot, the second replaces it again, and
    /// the third names files the revived snapshot holds. The carried snapshot
    /// and the current one must replay as the writer applied them.
    #[tokio::test]
    async fn buffered_commits_replay_as_the_writer_applied_them() {
        use crate::catalog::MetadataCatalog;
        use cayenne_metastore_actions::{Action, Kind, proto};

        const TABLE: &str = "t";
        let entry = |path: String, seq: i64| proto::FileEntry {
            path: path.clone(),
            rows: 1,
            size: 10,
            min_seq: seq,
            max_seq: seq,
            digest: Some(format!("d-{path}")),
            ..proto::FileEntry::default()
        };
        let files = |seq: i64| (0..32).map(|i| entry(format!("f{i}"), seq)).collect();
        let add = |snapshot: &str, files: Vec<proto::FileEntry>, upsert: bool| {
            Action::new(Kind::AddFiles(proto::AddFiles {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                files,
                upsert,
            }))
        };
        let set_current = |snapshot: &str| {
            Action::new(Kind::SetCurrentSnapshot(proto::SetCurrentSnapshot {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                expected_previous: None,
            }))
        };

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = Path::from("catalog");
        let domain = Domain::create_with_config(
            Arc::clone(&store),
            prefix.clone(),
            NativeCatalogConfig::default(),
            false,
            None,
            "",
            None,
        )
        .await
        .expect("create the log");
        domain
            .commit_actions(vec![
                Action::new(Kind::CreateTable(proto::CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..proto::CreateTable::default()
                })),
                add("s1", files(1), false),
                set_current("s1"),
            ])
            .await
            .expect("create the table");
        domain
            .commit_actions(vec![add("s2", files(1), false), set_current("s2")])
            .await
            .expect("replace s1");
        crate::catalog::with_deferred_commits(async {
            for actions in [
                vec![set_current("s1")],
                vec![add("s2", vec![entry("f0".into(), 2)], true)],
                vec![add("s3", files(1), false), set_current("s3")],
            ] {
                domain
                    .commit_actions(actions)
                    .await
                    .expect("buffer a commit");
            }
            domain.commit_pending().await.expect("publish the buffers");
        })
        .await;

        let written = domain.read().await.expect("the writer's state");
        let (_, opened) = Reader::open(Arc::clone(&store), prefix)
            .await
            .expect("open the log from storage");
        let replayed = replay_state(opened).expect("replay the log").state;
        let s3 = |state: &DatasetState| {
            state.tables[TABLE]
                .snapshot_manifest("s3")
                .expect("s3 is listed")
        };
        assert_eq!(s3(&replayed), s3(&written.state), "s3 replays as written");
        let current = |state: &DatasetState| {
            let table = &state.tables[TABLE];
            (
                table.current_snapshot_id.clone(),
                table.snapshot_manifest(&table.current_snapshot_id),
            )
        };
        assert_eq!(current(&replayed), current(&written.state));

        // A commit that publishes first for its table is still carried.
        domain
            .commit_actions(vec![add("s4", files(1), false), set_current("s4")])
            .await
            .expect("commit s4");
        let written = domain.read().await.expect("the writer's state");
        let (_, opened) = Reader::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("open the log from storage");
        let replayed = replay_state(opened).expect("replay the log");
        let carried: Vec<&proto::SnapshotDelta> = replayed
            .since_floor
            .iter()
            .flat_map(|(_, records)| records)
            .flat_map(|record| &record.actions)
            .filter_map(|action| match &action.kind {
                Some(Kind::AddFilesFrom(delta)) if delta.snapshot_id == "s4" => Some(delta),
                _ => None,
            })
            .collect();
        let [delta] = carried.as_slice() else {
            panic!("s4 shares every file with s3, so one record carries them: {carried:?}");
        };
        assert_eq!(
            delta.successor, "s3",
            "s4 is carried from the current snapshot"
        );
        assert!(
            delta.own.is_empty() && delta.added.is_empty(),
            "s4 holds exactly s3's files: {delta:?}"
        );
        assert_eq!(
            s3(&replayed.state),
            s3(&written.state),
            "s3 still replays as written"
        );
        assert_eq!(current(&replayed.state), current(&written.state));
    }

    /// The state can count a file as unsketched that no snapshot holds, which
    /// an older build's checkpoint can state, until a commit that compares
    /// every live file drops it. The table's readers and its next open never
    /// see it.
    #[tokio::test]
    async fn an_unsketched_file_that_is_gone_is_reported_to_nobody() {
        use crate::catalog::MetadataCatalog;
        use cayenne_metastore_actions::{Action, Kind, proto};

        const TABLE: &str = "t";
        let add = |snapshot: &str, path: &str| {
            Action::new(Kind::AddFiles(proto::AddFiles {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                files: vec![proto::FileEntry {
                    path: path.into(),
                    rows: 1,
                    size: 10,
                    sketch_pending: true,
                    ..proto::FileEntry::default()
                }],
                upsert: false,
            }))
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = Domain::create_with_config(
            Arc::clone(&store),
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "",
            None,
        )
        .await
        .expect("create the log");
        for actions in [
            vec![
                Action::new(Kind::CreateTable(proto::CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s".into(),
                    ..proto::CreateTable::default()
                })),
                add("s", "a"),
            ],
            vec![Action::new(Kind::MarkUnsketched(proto::FileKeys {
                table_id: TABLE.into(),
                keys: vec!["gone".into()],
            }))],
            vec![Action::new(Kind::ReplaceFiles(proto::ReplaceFiles {
                table_id: TABLE.into(),
                snapshot_id: "s".into(),
                inputs: vec!["a".into()],
                outputs: vec![proto::FileEntry {
                    path: "merged".into(),
                    rows: 1,
                    size: 10,
                    ..proto::FileEntry::default()
                }],
                applied_deletes: Vec::new(),
            }))],
        ] {
            domain.commit_actions(actions).await.expect("commit");
        }
        let unsketched = |state: &DatasetState| -> Vec<String> {
            state.tables[TABLE].unsketched.iter().cloned().collect()
        };
        let writer = domain.read().await.expect("the writer's state");
        assert_eq!(unsketched(&writer.state), ["gone", "merged"]);
        assert_eq!(
            domain.unsketched_files(TABLE).await.expect("read"),
            ["merged"]
        );
        let (_, opened) = Reader::open(store, Path::from("catalog"))
            .await
            .expect("open the log from storage");
        let replayed = writer.with_state(replay_state(opened).expect("replay the log").state);
        assert_eq!(unsketched(&replayed.state), ["gone", "merged"]);
        assert_eq!(replayed.unsketched_files(TABLE), ["merged"]);
    }

    /// Reopening a table keeps the stored settings that this build does not know:
    /// it writes nothing when no setting changes, and one record that still
    /// holds them when one does.
    #[tokio::test]
    async fn reopening_keeps_settings_of_another_version() {
        use crate::{
            catalog::MetadataCatalog as _,
            metadata::{CreateTableOptions, VortexConfig, settings_of_another_version},
        };
        use cayenne_metastore_actions::{Action, Kind, proto};
        let options = |scan: &str| CreateTableOptions {
            table_name: "orders".to_string(),
            schema: Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )])),
            primary_key: vec!["id".to_string()],
            on_conflict: None,
            base_path: "s3://bucket/v1/datasets/orders/data".to_string(),
            partition_column: None,
            vortex_config: VortexConfig {
                scan_concurrency: scan.parse().expect("a scan concurrency"),
                cluster_by: vec!["id".to_string()],
                ..VortexConfig::default()
            },
        };
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = Domain::create_with_config(
            Arc::clone(&store),
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "orders",
            None,
        )
        .await
        .expect("create the log");
        let id = domain
            .create_table(options("off"))
            .await
            .expect("create the table");
        // The stored settings, and how many records have set them.
        let stored = async || {
            let replayed = replayed_from(&store).await;
            let set = replayed
                .since_floor
                .iter()
                .flat_map(|(_, records)| records)
                .flat_map(|record| &record.actions)
                .filter(|action| matches!(action.kind, Some(Kind::SetConfig(_))))
                .count();
            let settings = replayed.state.tables[&id].vortex_config_json.clone();
            (settings.expect("stored settings"), set)
        };
        let (settings, set) = stored().await;
        assert_eq!(set, 0);
        let written = settings_of_another_version::write(&settings);
        domain
            .commit_actions(vec![Action::new(Kind::SetConfig(proto::SetConfig {
                table_id: id.clone(),
                vortex_config_json: Some(written.clone()),
                on_conflict_json: None,
            }))])
            .await
            .expect("write another version's settings");

        for _ in 0..2 {
            domain
                .create_table(options("off"))
                .await
                .expect("reopen the table");
            assert_eq!(stored().await, (written.clone(), 1), "nothing changed");
        }
        domain
            .create_table(options("3"))
            .await
            .expect("reopen the table with a changed setting");
        let (rewritten, set) = stored().await;
        assert_eq!(set, 2);
        settings_of_another_version::assert_kept(&rewritten, "3");
    }

    const ROWS_TABLE: &str = "t";
    const SLICE_POSITIONS: &str = "spice_sys_staged_batches/orders";
    const SLICE_ACTIVITY: &str = "spice_sys_staged_slice_activity/orders";

    /// A log holding the table [`ROWS_TABLE`] of dataset `orders`, in `store`.
    async fn log_with_a_table(store: &Arc<dyn ObjectStore>, config: NativeCatalogConfig) -> Domain {
        use cayenne_metastore_actions::{Action, Kind, proto};
        let domain = Domain::create_with_config(
            Arc::clone(store),
            Path::from("catalog"),
            config,
            false,
            None,
            "orders",
            None,
        )
        .await
        .expect("create the log");
        domain
            .commit_actions(vec![Action::new(Kind::CreateTable(proto::CreateTable {
                table_id: ROWS_TABLE.into(),
                name: "orders".into(),
                path: "data".into(),
                current_snapshot_id: "s0".into(),
                ..proto::CreateTable::default()
            }))])
            .await
            .expect("create the table");
        domain
    }

    /// An inline entry of [`ROWS_TABLE`] under `id`, holding `payload`.
    fn inline_entry(id: &str, payload: &[u8], rows: i64) -> crate::metadata::InlinedData {
        crate::metadata::InlinedData {
            inlined_id: id.to_string(),
            table_id: ROWS_TABLE.to_string(),
            partition_key: None,
            data_ipc: payload.to_vec(),
            encoding: crate::inline_payload::Encoding::ArrowIpc,
            record_count: rows,
            sequence_number: 0,
            created_at: String::new(),
        }
    }

    /// The counters a staged batch of slice `a` commits with its rows: its
    /// number as the slice's position, and `stamp` as the slice's activity.
    fn slice_counters(number: i64, stamp: i64) -> [(&'static str, Vec<(String, i64)>); 2] {
        [
            (SLICE_POSITIONS, vec![("a".to_string(), number)]),
            (SLICE_ACTIVITY, vec![("a".to_string(), stamp)]),
        ]
    }

    /// The log in `store`, replayed from what the store holds.
    async fn replayed_from(store: &Arc<dyn ObjectStore>) -> super::Replayed {
        let (_, opened) = Reader::open(Arc::clone(store), Path::from("catalog"))
            .await
            .expect("open the log from storage");
        replay_state(opened).expect("replay the log")
    }

    /// An inline entry's `(payload, rows, sequence)`, then slice `a`'s position
    /// and its activity, as a state holds them.
    type RowsAndCounters = (Option<(Vec<u8>, i64, i64)>, Option<i64>, Option<i64>);

    /// The inline entry `id` of [`ROWS_TABLE`] in `state`, and slice `a`'s
    /// position and activity.
    fn rows_and_counters(state: &DatasetState, id: &str) -> RowsAndCounters {
        let counter = |key: &str| {
            state
                .positions
                .get(&(key.to_string(), "a".to_string()))
                .map(|bytes| {
                    i64::from_be_bytes(bytes.as_slice().try_into().expect("an 8-byte counter"))
                })
        };
        (
            state.tables[ROWS_TABLE]
                .inlined_data
                .get(id)
                .map(|entry| (entry.raw_payload.to_vec(), entry.count, entry.seq)),
            counter(SLICE_POSITIONS),
            counter(SLICE_ACTIVITY),
        )
    }

    /// Inline rows and the counters given with them commit in one record of
    /// the log, and its replay yields both: the entry under its id with its
    /// payload, row count and sequence, and each counter at its value. An
    /// entry the table already holds is answered with its id and commits
    /// nothing, the counters given with it included, and the log goes on.
    #[tokio::test]
    async fn inline_rows_and_their_counters_commit_in_one_record() {
        use cayenne_metastore_actions::Kind;

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = log_with_a_table(&store, NativeCatalogConfig::default()).await;
        let counters = slice_counters(1, 1_000);
        let groups: Vec<(&str, &[(String, i64)])> = counters
            .iter()
            .map(|(key, counters)| (*key, counters.as_slice()))
            .collect();
        assert_eq!(
            domain
                .add_inlined_data_and_advance_counters(
                    ROWS_TABLE,
                    vec![inline_entry("e1", b"rows-1", 3)],
                    7,
                    &groups,
                    None,
                )
                .await
                .expect("commit the rows with the counters"),
            None,
            "the entry is new, so it commits"
        );

        let replayed = replayed_from(&store).await;
        let carrying: Vec<Vec<&'static str>> = replayed
            .since_floor
            .iter()
            .flat_map(|(_, records)| records)
            .filter(|record| {
                record.actions.iter().any(
                    |action| matches!(&action.kind, Some(Kind::AddInlinedData(row)) if row.id == "e1"),
                )
            })
            .map(|record| {
                record
                    .actions
                    .iter()
                    .map(|action| match &action.kind {
                        Some(Kind::AddInlinedData(_)) => "rows",
                        Some(Kind::AdvanceSourcePosition(position))
                            if position.source == SLICE_POSITIONS
                                && position.partition == "a"
                                && position.position == 1_i64.to_be_bytes() =>
                        {
                            "position"
                        }
                        Some(Kind::AdvanceSourcePosition(position))
                            if position.source == SLICE_ACTIVITY
                                && position.partition == "a"
                                && position.position == 1_000_i64.to_be_bytes() =>
                        {
                            "activity"
                        }
                        _ => "other",
                    })
                    .collect()
            })
            .collect();
        assert_eq!(
            carrying,
            vec![vec!["rows", "position", "activity"]],
            "one record carries the rows, the position and the activity, and nothing else"
        );
        assert_eq!(
            rows_and_counters(&replayed.state, "e1"),
            (Some((b"rows-1".to_vec(), 3, 7)), Some(1), Some(1_000)),
            "the replayed log holds the entry and both counters"
        );

        // The same entry again, with counters past the committed ones.
        let later = slice_counters(2, 2_000);
        let later_groups: Vec<(&str, &[(String, i64)])> = later
            .iter()
            .map(|(key, counters)| (*key, counters.as_slice()))
            .collect();
        assert_eq!(
            domain
                .add_inlined_data_and_advance_counters(
                    ROWS_TABLE,
                    vec![inline_entry("e1", b"rows-1-again", 3)],
                    8,
                    &later_groups,
                    None,
                )
                .await
                .expect("an entry the table holds is answered, not refused by the log"),
            Some("e1".to_string()),
            "the table already holds the entry"
        );
        assert_eq!(
            rows_and_counters(&replayed_from(&store).await.state, "e1"),
            (Some((b"rows-1".to_vec(), 3, 7)), Some(1), Some(1_000)),
            "an entry the table holds commits nothing: neither its rows nor the counters given with it"
        );
        assert_eq!(
            domain
                .add_inlined_data_and_advance_counters(
                    ROWS_TABLE,
                    vec![inline_entry("e2", b"rows-2", 1)],
                    8,
                    &later_groups,
                    None,
                )
                .await
                .expect("the log still accepts changes"),
            None
        );
        let state = replayed_from(&store).await.state;
        assert_eq!(
            rows_and_counters(&state, "e2"),
            (Some((b"rows-2".to_vec(), 1, 8)), Some(2), Some(2_000))
        );
        assert_eq!(
            rows_and_counters(&state, "e1").0,
            Some((b"rows-1".to_vec(), 3, 7)),
            "the first entry is kept as it was"
        );
    }

    /// Inline rows and their counters land together or not at all. When the
    /// store refuses the record, the log holds neither the entry nor a
    /// counter, and a retry commits both. When the store applies the record
    /// and its answer is lost, the log holds both, and a retry is answered
    /// that the table holds the entry.
    #[tokio::test]
    async fn inline_rows_and_their_counters_land_together_or_not_at_all() {
        use object_store_sim::{
            Op,
            fault::{Fault, FaultStore},
        };

        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let domain = log_with_a_table(
            &store,
            // No retry: the commit's first answer is its outcome.
            NativeCatalogConfig {
                publish_attempts: 0,
                ..NativeCatalogConfig::default()
            },
        )
        .await;
        let is_head = |path: &Path| path.as_ref().ends_with("/head");
        let commit = |id: &'static str, number: i64, stamp: i64| {
            let domain = &domain;
            async move {
                let counters = slice_counters(number, stamp);
                let groups: Vec<(&str, &[(String, i64)])> = counters
                    .iter()
                    .map(|(key, counters)| (*key, counters.as_slice()))
                    .collect();
                domain
                    .add_inlined_data_and_advance_counters(
                        ROWS_TABLE,
                        vec![inline_entry(id, id.as_bytes(), 2)],
                        number,
                        &groups,
                        None,
                    )
                    .await
            }
        };
        // Once the log has read its state back after a commit that failed.
        let retried = |id: &'static str, number: i64, stamp: i64| {
            let commit = &commit;
            async move {
                tokio::time::timeout(std::time::Duration::from_secs(30), async {
                    loop {
                        match commit(id, number, stamp).await {
                            Ok(held) => break held,
                            Err(_) => {
                                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                            }
                        }
                    }
                })
                .await
                .expect("the log accepts changes again once it has read its state back")
            }
        };

        // The log's writer sends a record's head three times before it gives
        // up: refuse all three.
        let refused_heads = || {
            faults
                .blocked()
                .iter()
                .filter(|(path, _, _)| is_head(path))
                .count()
        };
        let refused_before = refused_heads();
        for _ in 0..3 {
            faults.arm(Op::Cas, is_head, Fault::Fail);
        }
        let error = commit("e1", 1, 1_000)
            .await
            .expect_err("a commit the store refused fails");
        assert_eq!(
            refused_heads() - refused_before,
            3,
            "precondition: the record was refused, got: {error}"
        );
        assert_eq!(
            rows_and_counters(&replayed_from(&store).await.state, "e1"),
            (None, None, None),
            "a refused record leaves neither the rows nor a counter"
        );
        assert_eq!(
            retried("e1", 1, 1_000).await,
            None,
            "the retry of a record that did not land commits it"
        );
        assert_eq!(
            rows_and_counters(&replayed_from(&store).await.state, "e1"),
            (Some((b"e1".to_vec(), 2, 1)), Some(1), Some(1_000))
        );

        // The record lands and its answer is lost, and the log writer's own
        // read of the head fails too, so the commit reports a failure.
        let seen = faults.log().len();
        faults.arm(Op::Cas, is_head, Fault::DropResponse);
        faults.arm(Op::Get, is_head, Fault::Fail);
        commit("e2", 2, 2_000)
            .await
            .expect_err("a commit whose answer was lost reports a failure");
        assert_eq!(
            faults.log()[seen..]
                .iter()
                .filter(|applied| applied.op == Op::Cas && is_head(&applied.path))
                .map(|applied| applied.result.is_ok())
                .next(),
            Some(true),
            "precondition: the record was applied and its answer lost"
        );
        assert_eq!(
            rows_and_counters(&replayed_from(&store).await.state, "e2"),
            (Some((b"e2".to_vec(), 2, 2)), Some(2), Some(2_000)),
            "a record that landed holds the rows and both counters"
        );
        assert_eq!(
            retried("e2", 2, 2_000).await,
            Some("e2".to_string()),
            "the retry of a record that landed finds its entry"
        );
    }

    /// Over seeded tables and batches, the lookup of a batch's files answers as
    /// a walk of every file the table names does, and names the same file.
    #[test]
    fn the_first_named_file_is_the_one_a_walk_of_every_file_finds() {
        use crate::metadata::SnapshotFile;
        use cayenne_metastore_actions::{TableState, proto};

        fn walk(table: &TableState, files: &[SnapshotFile]) -> Option<String> {
            if let Some(retired) = files.iter().find(|file| {
                table
                    .retired
                    .contains_key(&TableState::file_key(&file.file_path))
            }) {
                return Some(retired.file_path.clone());
            }
            let declared: std::collections::HashSet<&str> =
                files.iter().map(|file| file.file_path.as_str()).collect();
            table
                .files
                .keys()
                .find(|(_, path)| declared.contains(path.as_ref()))
                .map(|(_, path)| path.to_string())
        }

        let file = |snapshot: u64, path: u64| SnapshotFile {
            table_id: ROWS_TABLE.to_string(),
            snapshot_id: format!("s{snapshot}"),
            file_path: format!("data/f{path}.vortex"),
            row_count: 1,
            file_size_bytes: 10,
            min_sequence: 1,
            max_sequence: 1,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        // How often each case came up, so none is missed unnoticed.
        let (mut empty, mut unnamed, mut retired, mut several, mut in_two) = (0, 0, 0, 0, 0);
        for seed in 1..=5_000_u64 {
            let mut state = seed;
            let mut next = |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % bound
            };
            let mut table = TableState::default();
            for _ in 0..next(30) {
                let file = file(next(4), next(30));
                table.files.insert(
                    (
                        file.snapshot_id.as_str().into(),
                        file.file_path.as_str().into(),
                    ),
                    Arc::new(proto::FileEntry::default()),
                );
            }
            // A retired file keeps its entry while a replaced snapshot names it.
            for _ in 0..next(4) {
                let path = file(0, next(30)).file_path;
                table.retired.insert(TableState::file_key(&path), 10);
            }
            for _ in 0..next(6) {
                let gone = file(next(4), next(30));
                table
                    .files
                    .remove(&(gone.snapshot_id.into(), gone.file_path.into()));
            }
            let batch: Vec<SnapshotFile> = (0..next(5)).map(|_| file(next(5), next(30))).collect();

            let expected = walk(&table, &batch);
            assert_eq!(
                super::first_named_file(&table, &batch),
                expected,
                "seed {seed}: batch {batch:?} of {table:?}"
            );

            let snapshots_with = |path: &str| {
                table
                    .files
                    .keys()
                    .filter(|(_, held)| held.as_ref() == path)
                    .count()
            };
            let is_retired = |file: &SnapshotFile| {
                table
                    .retired
                    .contains_key(&TableState::file_key(&file.file_path))
            };
            let named = batch
                .iter()
                .filter(|file| snapshots_with(&file.file_path) > 0)
                .count();
            empty += usize::from(batch.is_empty());
            unnamed += usize::from(!batch.is_empty() && expected.is_none());
            if batch.iter().any(is_retired) {
                retired += 1;
            } else {
                several += usize::from(named > 1);
                in_two += usize::from(batch.iter().any(|file| snapshots_with(&file.file_path) > 1));
            }
        }
        for (case, count) in [
            ("an empty batch", empty),
            ("a batch the table names no file of", unnamed),
            ("a retired file", retired),
            ("several named files", several),
            ("a file two snapshots name", in_two),
        ] {
            assert!(count >= 100, "{case} came up {count} times");
        }
    }

    /// Files whose record the store refused are not answered as files the
    /// table names. The refused record stays applied to the log's own state
    /// until the log has read its state back, so a second call made at once
    /// must not judge the files by that state: it commits nothing, as the
    /// first did, and a call made once the log accepts changes again commits
    /// the files with their counters.
    #[tokio::test]
    async fn files_whose_record_was_refused_are_not_answered_as_named() {
        use object_store_sim::{
            Op,
            fault::{Fault, FaultStore},
        };

        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let domain = log_with_a_table(
            &store,
            // No retry: the commit's first answer is its outcome.
            NativeCatalogConfig {
                publish_attempts: 0,
                ..NativeCatalogConfig::default()
            },
        )
        .await;
        let is_head = |path: &Path| path.as_ref().ends_with("/head");
        let file = crate::metadata::SnapshotFile {
            table_id: ROWS_TABLE.to_string(),
            snapshot_id: "s0".to_string(),
            file_path: "data/f1.vortex".to_string(),
            row_count: 2,
            file_size_bytes: 10,
            min_sequence: 1,
            max_sequence: 1,
            digest: None,
            e_tag: None,
            recorded_statistics: None,
            partition_values: None,
            sketch_pending: false,
            layout: None,
        };
        let counters = slice_counters(1, 1_000);
        let groups: Vec<(&str, &[(String, i64)])> = counters
            .iter()
            .map(|(key, counters)| (*key, counters.as_slice()))
            .collect();
        let commit = || {
            domain.add_new_snapshot_files_and_advance_counters(
                ROWS_TABLE,
                std::slice::from_ref(&file),
                &[],
                &groups,
                None,
            )
        };
        // The files the table names and slice `a`'s position, as the store
        // holds them.
        let stored = || async {
            let state = replayed_from(&store).await.state;
            let files: Vec<String> = state.tables[ROWS_TABLE]
                .files
                .keys()
                .map(|(_, path)| path.to_string())
                .collect();
            (files, rows_and_counters(&state, "none").1)
        };

        // The log's writer sends a record's head three times before it gives
        // up: refuse all three.
        let refused_heads = || {
            faults
                .blocked()
                .iter()
                .filter(|(path, _, _)| is_head(path))
                .count()
        };
        let refused_before = refused_heads();
        for _ in 0..3 {
            faults.arm(Op::Cas, is_head, Fault::Fail);
        }
        let error = commit()
            .await
            .expect_err("a commit the store refused fails");
        assert_eq!(
            refused_heads() - refused_before,
            3,
            "precondition: the record was refused, got: {error}"
        );
        assert_eq!(
            stored().await,
            (Vec::new(), None),
            "precondition: a refused record leaves neither the file nor a counter"
        );

        // At once, before the log has read its state back.
        let again = commit().await;
        assert!(
            !matches!(again, Ok(Some(_))),
            "files whose record never committed are not answered as files the table names, got: {again:?}"
        );
        let committed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                match commit().await {
                    Ok(named) => break named,
                    Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
                }
            }
        })
        .await
        .expect("the log accepts changes again once it has read its state back");
        let (files, position) = stored().await;
        assert_eq!(
            (files, position),
            (vec!["data/f1.vortex".to_string()], Some(1)),
            "the files and their counters are committed, whichever call committed them: the last answered {committed:?}"
        );
    }

    /// A compaction naming every file of a large table is restated and applied
    /// away from the runtime thread: a task beside the commit, on the same
    /// single-threaded runtime, keeps running while it does.
    #[tokio::test]
    async fn a_large_compaction_commit_leaves_its_runtime_thread_free() {
        use cayenne_metastore_actions::{Action, Kind, proto};
        use std::sync::atomic::{AtomicBool, Ordering};

        const TABLE: &str = "t";
        const FILES: usize = 50_000;
        let entry = |i: usize| proto::FileEntry {
            path: format!("f{i:06}"),
            rows: 1,
            size: 10,
            min_seq: 1,
            max_seq: 1,
            digest: Some(format!("d-{i}")),
            ..proto::FileEntry::default()
        };
        let add = |snapshot: &str, files: Vec<proto::FileEntry>| {
            Action::new(Kind::AddFiles(proto::AddFiles {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                files,
                upsert: false,
            }))
        };
        let set_current = |snapshot: &str| {
            Action::new(Kind::SetCurrentSnapshot(proto::SetCurrentSnapshot {
                table_id: TABLE.into(),
                snapshot_id: snapshot.into(),
                expected_previous: None,
            }))
        };

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = Domain::create_with_config(
            Arc::clone(&store),
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            false,
            None,
            "",
            None,
        )
        .await
        .expect("create the log");
        domain
            .commit_actions(vec![
                Action::new(Kind::CreateTable(proto::CreateTable {
                    table_id: TABLE.into(),
                    name: TABLE.into(),
                    path: "data".into(),
                    current_snapshot_id: "s0".into(),
                    ..proto::CreateTable::default()
                })),
                add("s1", (0..FILES).map(entry).collect()),
                set_current("s1"),
            ])
            .await
            .expect("create the table");

        // The compaction rewrites a tenth of the files and keeps the rest.
        // A task beside the commit counts how often it runs. Applied on this
        // thread, the commit lets it run only at its own few `.await`s: about
        // once. Applied away from it, the task runs thousands of times even on a
        // slow machine.
        let stop = Arc::new(AtomicBool::new(false));
        let ticker = tokio::spawn({
            let stop = Arc::clone(&stop);
            async move {
                let mut ticks = 0_u64;
                while !stop.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                    ticks += 1;
                }
                ticks
            }
        });
        tokio::task::yield_now().await;
        domain
            .commit_actions(vec![
                add("s2", (FILES / 10..FILES + FILES / 10).map(entry).collect()),
                set_current("s2"),
            ])
            .await
            .expect("commit the compaction");
        stop.store(true, Ordering::Release);
        let ticks = ticker.await.expect("the ticker runs to the end");
        eprintln!("{ticks} ticks beside the compaction commit");

        let written = domain.read().await.expect("the writer's state");
        let (_, opened) = Reader::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("open the log from storage");
        let replayed = replay_state(opened).expect("replay the log");
        let carried = replayed
            .since_floor
            .iter()
            .flat_map(|(_, records)| records)
            .flat_map(|record| &record.actions)
            .any(|action| {
                matches!(&action.kind, Some(Kind::AddFilesFrom(delta)) if delta.snapshot_id == "s2")
            });
        assert!(carried, "the compaction is carried from s1");
        let s2 = |state: &DatasetState| {
            state.tables[TABLE]
                .snapshot_manifest("s2")
                .expect("s2 is listed")
        };
        assert_eq!(
            s2(&replayed.state),
            s2(&written.state),
            "s2 replays as written"
        );
        assert_eq!(s2(&written.state).len(), FILES);
        assert!(
            ticks > 100,
            "a task beside the commit ran only {ticks} times while it applied"
        );
    }

    /// The value a read of `replica` returns after following the head, which
    /// must not take long. [`Domain::read`] would answer from the state last
    /// published, without the wait a takeover could cause.
    async fn read_promptly(replica: &Domain, when: &str) -> Option<Vec<u8>> {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            replica.sidecar_value(KEY),
        )
        .await
        .unwrap_or_else(|_| panic!("a read waited {when}"))
        .expect("read the replica")
    }

    const AGAIN_VALUE: &[u8] = b"created-again";

    /// Drop the log of [`replica_ready_to_take_over_on`], its leases under it
    /// included, and create it again holding [`AGAIN_VALUE`].
    async fn create_log_again(store: &Arc<dyn ObjectStore>) {
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;

        let prefix = Path::from("catalog");
        let objects: Vec<_> = store
            .list(Some(&prefix))
            .try_collect()
            .await
            .expect("list the log");
        for object in objects {
            store.delete(&object.location).await.expect("drop the log");
        }
        Domain::create_with_config(
            Arc::clone(store),
            prefix,
            NativeCatalogConfig::default(),
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("create the log again")
        .set_sidecar_value(KEY, Some(AGAIN_VALUE.to_vec()))
        .await
        .expect("commit to the new log");
    }

    /// What `step` gives, which must come within a bound, so that a schedule
    /// that goes wrong fails at the step it missed instead of hanging.
    async fn soon<T>(what: &str, step: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(std::time::Duration::from_secs(30), step)
            .await
            .unwrap_or_else(|_| panic!("did not happen in time: {what}"))
    }

    /// A takeover whose head write the store does not answer keeps no read of
    /// the replica waiting, and still takes the log over once it is answered.
    #[tokio::test]
    async fn a_replica_serves_reads_while_its_takeover_waits_for_the_store() {
        use object_store_sim::Op;
        use object_store_sim::fault::{Fault, FaultStore};

        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let instances =
            replica_ready_to_take_over_on(Arc::clone(&faults) as Arc<dyn ObjectStore>).await;
        let replica = Arc::clone(&instances.replica);
        faults.arm(Op::Cas, |path| path.as_ref() == "catalog/head", Fault::Hold);
        let taking = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move { replica.take_over_at(10, false).await }
        });
        let write = faults.wait_held(None).await;

        assert_eq!(
            read_promptly(&replica, "for the takeover's head write").await,
            Some(LATEST_VALUE.to_vec()),
            "the replica follows the writer's commits during its takeover"
        );
        assert!(!taking.is_finished(), "precondition: the takeover waits");

        faults.deliver(write).await.expect("apply the head write");
        assert_eq!(
            read_promptly(&replica, "for the head write's answer").await,
            Some(LATEST_VALUE.to_vec())
        );
        faults.answer(write).expect("answer the head write");
        assert!(
            taking
                .await
                .expect("the takeover ends")
                .expect("take the log over"),
            "this instance did not write the log before"
        );
        assert_eq!(replica.writer_generation().await, Some(10));
        assert!(
            !replica.data_writes.allows(),
            "the unit, not the takeover, opens the data writes"
        );
        assert_eq!(
            read_promptly(&replica, "after the takeover").await,
            Some(LATEST_VALUE.to_vec())
        );
    }

    /// While a takeover waits for its head write's answer, another instance
    /// takes the log over and commits, and the replica serves that commit. The
    /// takeover then ends as fenced: the writer it opened lacks the commit, and
    /// reads must not go back to before it.
    #[tokio::test]
    async fn a_takeover_never_takes_back_a_commit_its_replica_served() {
        use object_store_sim::Op;
        use object_store_sim::fault::{Fault, FaultStore};

        const NEWER_VALUE: &[u8] = b"later-writer";

        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let instances = replica_ready_to_take_over_on(Arc::clone(&store)).await;
        let replica = Arc::clone(&instances.replica);
        faults.arm(Op::Cas, |path| path.as_ref() == "catalog/head", Fault::Hold);
        let taking = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move { replica.take_over_at(10, false).await }
        });
        let write = faults.wait_held(None).await;
        faults.deliver(write).await.expect("apply the head write");

        let later = Domain::open_with_config(
            store,
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("another instance takes the log over");
        assert_eq!(later.writer_generation().await, Some(11));
        later
            .set_sidecar_value(KEY, Some(NEWER_VALUE.to_vec()))
            .await
            .expect("the later writer commits");
        assert_eq!(
            read_promptly(&replica, "for the takeover").await,
            Some(NEWER_VALUE.to_vec()),
            "precondition: the replica served the later writer's commit"
        );

        faults.answer(write).expect("answer the head write");
        let taken = taking.await.expect("the takeover ends");
        assert_eq!(
            read_promptly(&replica, "after the takeover").await,
            Some(NEWER_VALUE.to_vec()),
            "reads went back to before a commit the replica had served"
        );
        assert_eq!(
            taken.expect_err("the takeover is fenced").to_string(),
            format!("Invalid operation: {}", super::fenced_message("orders"))
        );
        assert_eq!(replica.writer_generation().await, None);
    }

    /// While a takeover waits for its head write's answer, another instance
    /// takes the log over and commits nothing yet, and the replica follows its
    /// generation. The takeover ends as fenced on the generation alone.
    #[tokio::test]
    async fn a_takeover_is_fenced_by_a_later_writer_that_committed_nothing() {
        use object_store_sim::Op;
        use object_store_sim::fault::{Fault, FaultStore};

        let faults = Arc::new(FaultStore::new(Arc::new(InMemory::new())));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let instances = replica_ready_to_take_over_on(Arc::clone(&store)).await;
        let replica = Arc::clone(&instances.replica);
        faults.arm(Op::Cas, |path| path.as_ref() == "catalog/head", Fault::Hold);
        let taking = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move { replica.take_over_at(10, false).await }
        });
        let write = soon("the takeover raises the head", faults.wait_held(None)).await;
        faults.deliver(write).await.expect("apply the head write");
        let (opened, _) = Reader::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("read the head the takeover raised");

        let later = Domain::open_with_config(
            store,
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("another instance takes the log over");
        assert_eq!(later.writer_generation().await, Some(11));
        assert_eq!(
            read_promptly(&replica, "for the takeover").await,
            Some(LATEST_VALUE.to_vec())
        );
        let followed = soon(
            "the replica is free while the takeover waits",
            replica.inner.take(),
        )
        .await
        .settled_head()
        .cloned()
        .expect("the replica serves reads");
        assert_eq!(
            (followed.lease, followed.commit),
            (11, opened.state().head.commit),
            "precondition: only the generation moved past the takeover's"
        );

        faults.answer(write).expect("answer the head write");
        let taken = soon("the takeover ends", taking)
            .await
            .expect("join the takeover");
        assert_eq!(
            taken.expect_err("the takeover is fenced").to_string(),
            format!("Invalid operation: {}", super::fenced_message("orders"))
        );
        assert_eq!(replica.writer_generation().await, None);
    }

    /// A log created again at the same prefix is another log, which only
    /// deleting state under running instances leaves there. A replica of the
    /// old one refuses to take it over and answers nothing from it, and the
    /// refused attempt loses none of its commits: opening it afresh, as a
    /// restart does, writes it.
    #[tokio::test]
    async fn a_replica_refuses_to_take_over_a_log_created_again() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let instances = replica_ready_to_take_over_on(Arc::clone(&store)).await;
        let replica = &instances.replica;
        let followed = replica
            .inner
            .take()
            .await
            .settled_head()
            .cloned()
            .expect("the replica serves reads");
        create_log_again(&store).await;
        let (created, _) = Reader::open(Arc::clone(&store), Path::from("catalog"))
            .await
            .expect("read the new log");
        assert!(
            followed.lease <= 10 && followed.commit <= created.state().head.commit,
            "precondition: only the incarnation refuses the takeover"
        );

        assert_eq!(
            replica
                .take_over_at(10, false)
                .await
                .expect_err("the log is another one")
                .to_string(),
            format!("Invalid operation: {}", super::fenced_message("orders"))
        );
        assert_eq!(replica.writer_generation().await, None);
        let read = soon("the read ends", replica.sidecar_value(KEY))
            .await
            .expect_err("the replica's log is gone")
            .to_string();
        assert!(read.contains("replaced or regressing log"), "{read}");

        let restarted = Domain::open_with_config(
            store,
            Path::from("catalog"),
            NativeCatalogConfig::default(),
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("open the new log afresh");
        assert_eq!(restarted.writer_generation().await, Some(11));
        assert_eq!(
            read_promptly(&restarted, "after a restart").await,
            Some(AGAIN_VALUE.to_vec())
        );
    }

    /// While a takeover that opened the log waits to be installed, the log is
    /// dropped and created again, and the replica serves the new one: its
    /// cursor was behind the old log's checkpoint, so it read the log again
    /// from the head. The takeover then ends as fenced: the writer it opened
    /// is on the dropped log, and reads must not go back to it.
    #[tokio::test]
    async fn a_takeover_never_takes_back_a_log_created_again_its_replica_served() {
        use object_store_sim::Op;
        use object_store_sim::fault::{Fault, FaultStore};

        // Requests made to it directly pass the faults: the reads held below are
        // then only the replica's, and none of a checkpoint's collection.
        let storage: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let faults = Arc::new(FaultStore::new(Arc::clone(&storage)));
        let store: Arc<dyn ObjectStore> = Arc::clone(&faults) as Arc<dyn ObjectStore>;
        let instances = replica_ready_to_take_over_on(Arc::clone(&store)).await;
        let replica = Arc::clone(&instances.replica);
        let prefix = Path::from("catalog");

        // A checkpoint past the replica's cursor, so its next poll asks for
        // the log to be read again.
        let followed = replica
            .inner
            .take()
            .await
            .settled_head()
            .cloned()
            .expect("the replica serves reads");
        let checkpointing = Domain::open_with_config(
            Arc::clone(&storage),
            prefix.clone(),
            NativeCatalogConfig {
                log: object_store_occ::headlog::HeadLogConfig {
                    batch_max_records: 2,
                    max_listed_batches: 4,
                    ..object_store_occ::headlog::HeadLogConfig::default()
                },
                checkpoint_after_batches: 1,
                ..NativeCatalogConfig::default()
            },
            true,
            None,
            "orders",
            None,
        )
        .await
        .expect("open the log to checkpoint it");
        let mut commits = 0u8;
        loop {
            let (reader, _) = Reader::open(Arc::clone(&storage), prefix.clone())
                .await
                .expect("read the log");
            if reader.state().head.floor > followed.commit {
                break;
            }
            commits += 1;
            assert!(commits < 32, "no checkpoint passed the replica's cursor");
            // Another value each time: setting the one it holds commits nothing.
            checkpointing
                .set_sidecar_value(KEY, Some(vec![commits]))
                .await
                .expect("commit to the old log");
            // A checkpoint's upload finishes between commits.
            tokio::task::yield_now().await;
        }

        faults.arm(Op::Cas, |path| path.as_ref() == "catalog/head", Fault::Hold);
        let taking = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move { replica.take_over_at(10, false).await }
        });
        let write = soon("the takeover raises the head", faults.wait_held(None)).await;
        faults.deliver(write).await.expect("apply the head write");

        let (old_log, _) = Reader::open(Arc::clone(&storage), prefix.clone())
            .await
            .expect("read the old log");
        let cursor = soon(
            "the replica is free while the takeover waits",
            replica.inner.take(),
        )
        .await
        .settled_head()
        .expect("the replica serves reads")
        .commit;
        assert_eq!(cursor, followed.commit, "precondition: no read moved it");
        assert!(
            old_log.state().head.floor > cursor,
            "precondition: the old log's checkpoint, at commit {}, passed the replica's cursor, {cursor}",
            old_log.state().head.floor
        );

        // The replica polls the old head, which sends it to read the log
        // again, and the log is created again before that read.
        faults.gate_reads(|path| path.as_ref() == "catalog/head");
        let reading = tokio::spawn({
            let replica = Arc::clone(&replica);
            async move { replica.sidecar_value(KEY).await }
        });
        soon("the replica reads the log again", faults.wait_gated(1)).await;
        create_log_again(&storage).await;
        faults.open_reads();
        assert_eq!(
            soon("the read ends", reading)
                .await
                .expect("join the read")
                .expect("read the replica"),
            Some(AGAIN_VALUE.to_vec()),
            "precondition: the replica served the log created again"
        );
        let served = soon(
            "the replica is free while the takeover waits",
            replica.inner.take(),
        )
        .await
        .settled_head()
        .cloned()
        .expect("the replica serves reads");
        assert_ne!(
            served.incarnation, followed.incarnation,
            "precondition: the replica moved to another incarnation"
        );
        assert!(
            served.lease < 10,
            "precondition: the takeover's generation does not refuse it: {}",
            served.lease
        );
        assert!(!taking.is_finished(), "precondition: the takeover waits");

        faults.answer(write).expect("answer the head write");
        let taken = soon("the takeover ends", taking)
            .await
            .expect("join the takeover");
        assert_eq!(
            read_promptly(&replica, "after the takeover").await,
            Some(AGAIN_VALUE.to_vec()),
            "reads went back to the dropped log after the replica had served the new one"
        );
        assert_eq!(
            taken.expect_err("the takeover is fenced").to_string(),
            format!("Invalid operation: {}", super::fenced_message("orders"))
        );
        assert_eq!(replica.writer_generation().await, None);
    }

    #[tokio::test]
    async fn writer_publication_never_exposes_replica_state_as_writer_state() {
        let instances = replica_ready_to_take_over().await;
        let replica = &instances.replica;
        let observed = Arc::new(Mutex::new(None));
        let observed_in_hook = Arc::clone(&observed);
        *replica.inner.between_role_and_state.lock() = Some(Box::new(move |slot| {
            *observed_in_hook.lock() = Some(slot.published_by_writer().as_deref().and_then(value));
        }));

        take_over(replica).await;
        assert_eq!(
            observed.lock().clone(),
            Some(None),
            "the role transition exposed the replica's published state as writer state"
        );
        assert_eq!(
            replica.sidecar_value(KEY).await.expect("read writer state"),
            Some(LATEST_VALUE.to_vec())
        );
    }

    /// A replica that takes over after another writer committed serves the
    /// commit that writer's head names, and a takeover that commits nothing
    /// moves no stamp.
    #[tokio::test]
    async fn a_takeover_serves_the_commit_of_the_head_it_took_over() {
        let instances = replica_ready_to_take_over().await;
        let replica = &instances.replica;
        let before = replica.read().await.expect("the replica's state");
        let (store, prefix) = (Arc::clone(&before.store), before.prefix.clone());
        let replica_commit = before.commit;
        drop(before);
        let head = head_commit(&store, &prefix).await;
        assert!(
            replica_commit < head,
            "premise: the writer committed after the replica's state"
        );

        take_over(replica).await;
        assert_eq!(
            replica.sidecar_value(KEY).await.expect("read writer state"),
            Some(LATEST_VALUE.to_vec()),
            "premise: the takeover finished"
        );
        assert_eq!(
            replica.read().await.expect("the writer's state").commit,
            head_commit(&store, &prefix).await
        );
    }

    #[tokio::test]
    async fn takeover_opens_data_writes_after_publishing_writer_state() {
        let instances = replica_ready_to_take_over().await;
        let replica = &instances.replica;
        let observed = Arc::new(Mutex::new(None));
        let observed_in_hook = Arc::clone(&observed);
        let gate = replica.data_writes.clone();
        *replica.inner.after_writer_gate_open.lock() = Some(Box::new(move |slot| {
            *observed_in_hook.lock() =
                Some((gate.allows(), slot.published().as_deref().and_then(value)));
        }));

        take_over(replica).await;
        assert_eq!(
            observed.lock().clone(),
            Some((true, Some(LATEST_VALUE.to_vec()))),
            "the data-write gate opened before the writer state was published"
        );
        assert_eq!(
            value(&replica.read().await.expect("read published writer state")),
            Some(LATEST_VALUE.to_vec())
        );
    }

    /// A read waiting for the state behind a transaction's reservation, when
    /// the reservation holder's commit leaves the log reading its state back:
    /// the read answers within the read-back wait, with the stopped log's
    /// error, rather than wait for the reservation to be released.
    #[tokio::test]
    async fn a_read_behind_a_reservation_is_bounded_once_the_log_reads_its_state_back() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let domain = Arc::new(
            Domain::create_with_config(
                store,
                Path::from("catalog"),
                NativeCatalogConfig {
                    read_back_wait: std::time::Duration::from_millis(300),
                    ..NativeCatalogConfig::default()
                },
                true,
                None,
                "orders",
                None,
            )
            .await
            .expect("create the log"),
        );
        domain
            .set_sidecar_value(KEY, Some(LATEST_VALUE.to_vec()))
            .await
            .expect("commit");
        let reservation = domain.inner.reserve().await;
        let mut read = Box::pin(async { domain.read().await.map(|_| ()) });
        // Polled once: the read has found the log serving and waits for the
        // state behind the reservation.
        assert!(
            futures::poll!(read.as_mut()).is_pending(),
            "the read waits behind the reservation"
        );
        let mut initialization = Box::pin(domain.read_for_initialization());
        assert!(
            futures::poll!(initialization.as_mut()).is_pending(),
            "initialization waits while committed state is reserved"
        );
        {
            // The holder's commit leaves the log reading its state back; the
            // recovery is kept from running, as one waiting on storage would be.
            let mut lease = domain.inner.take_reserved().await;
            lease.stop = Some(super::super::Stop::Unresolved);
            lease.recovering = true;
        }
        assert!(
            matches!(
                futures::poll!(initialization.as_mut()),
                std::task::Poll::Ready(Err(crate::CatalogError::StateRecoveryPending { .. }))
            ),
            "initialization observes recovery beginning while it was queued"
        );
        let started = std::time::Instant::now();
        let read = tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("the read answers within the read-back wait, not when the reservation ends");
        let error = read.expect_err("the log is reading its state back");
        assert!(
            matches!(&error, crate::CatalogError::StateRecoveryPending { .. }),
            "a blocked read reports typed pending recovery, not a permanent configuration error: {error}"
        );
        assert!(
            error.to_string().contains("is reading its state back"),
            "the stopped log's error: {error}"
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(2),
            "answered after {:?}",
            started.elapsed()
        );
        drop(reservation);

        let fenced_message = {
            let mut lease = domain.inner.take().await;
            lease.stop = Some(super::super::Stop::Fenced);
            lease.stop_message(super::super::Stop::Fenced)
        };
        let fenced = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            domain.read_for_initialization().await.map(|_| ())
        })
        .await
        .expect("fenced initialization keeps the bounded read deadline")
        .expect_err("the fenced state is not readable");
        assert_eq!(
            fenced.to_string(),
            format!("Invalid operation: {fenced_message}")
        );
        assert!(matches!(
            fenced,
            crate::CatalogError::WrittenByAnotherInstance { .. }
        ));
    }

    /// A table's new blobs are named under its directory only when its data is a
    /// dataset folder's data in the catalog's location, whether the catalog's own
    /// log holds the table or a dataset's log does: the catalog's `datasets/`
    /// folder is beside its own log, and holds each dataset's log. Any other
    /// table's blobs go by digest under the log's `objects/blobs/`, never at a key
    /// derived from a data path the location does not hold (#17674).
    #[tokio::test]
    async fn new_blobs_are_named_only_for_data_in_a_dataset_folder() {
        use crate::MetadataCatalog;
        use crate::metadata::{CreateTableOptions, VortexConfig};
        use futures::TryStreamExt;
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("id", arrow::datatypes::DataType::Int64, false),
        ]));
        let mut placed = Vec::new();
        for (prefix, dataset) in [
            ("v1/catalog", ""),
            (
                "v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000",
                "orders",
            ),
        ] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let domain = Domain::create_with_config(
                Arc::clone(&store),
                Path::from(prefix),
                NativeCatalogConfig::default(),
                false,
                None,
                dataset,
                None,
            )
            .await
            .expect("create the log");
            for (name, data) in [
                (
                    "inside",
                    "s3://bucket/v1/datasets/orders-0190c2c4-0000-7000-8000-000000000000/data",
                ),
                (
                    "outside",
                    "s3://bucket/elsewhere/v1/datasets/events-0190c2c4-0000-7000-8000-000000000001/data",
                ),
            ] {
                let id = domain
                    .create_table(CreateTableOptions {
                        table_name: name.to_string(),
                        schema: Arc::clone(&schema),
                        primary_key: vec!["id".to_string()],
                        on_conflict: None,
                        base_path: data.to_string(),
                        partition_column: None,
                        vortex_config: VortexConfig::default(),
                    })
                    .await
                    .expect("create the table");
                let named = domain
                    .committed_file_keys(&id)
                    .await
                    .expect("read the committed keys")
                    .expect("settled state")
                    .into_iter()
                    .filter(|key| key.starts_with("blobs/"))
                    .count();
                // Objects at the table's directory, `<data path's key>/<id>`.
                let data_key = data.strip_prefix("s3://bucket/").expect("a bucket URL");
                let under_data = store
                    .list(Some(&Path::from(format!("{data_key}/{id}"))))
                    .try_collect::<Vec<_>>()
                    .await
                    .expect("list the table's directory")
                    .len();
                placed.push((dataset, name, named, under_data));
            }
            let by_digest = store
                .list(Some(&Path::from(prefix).join("objects").join("blobs")))
                .try_collect::<Vec<_>>()
                .await
                .expect("list the log's blobs")
                .len();
            placed.push((dataset, "by digest", by_digest, 0));
        }
        assert_eq!(
            placed,
            vec![
                ("", "inside", 1, 1),
                ("", "outside", 0, 0),
                ("", "by digest", 1, 0),
                ("orders", "inside", 1, 1),
                ("orders", "outside", 0, 0),
                ("orders", "by digest", 1, 0),
            ],
            "each log names the schema blob of the table whose data is in a dataset \
             folder under the table's directory, and keeps the other's by digest"
        );
    }
}
