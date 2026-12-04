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
    fenced_message, invalid, refused_change_message, replica_change_message,
    slot::{StateLease, StateSlot},
    subject,
    unit::{OpenAs, Units},
};
use crate::{
    catalog::{CatalogError, CatalogResult},
    metadata::{CreateTableOptions, TableStatistics},
};
use arrow_schema::SchemaRef;
use cayenne_metastore_actions::{Action, DatasetState, Kind, ObjRef, Record, proto};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use object_store_occ::headlog::{Collector, Group, HeadLog, Opened, Poll, Reader, Writer};
use parking_lot::Mutex;
use prost::Message;
use std::sync::Arc;
use tokio::sync::Notify;

impl Domain {
    /// The dataset this log holds; empty for the name registry.
    pub(super) fn dataset_name(&self) -> &str {
        &self.name
    }

    /// Where the log is, for what it reports.
    pub(super) async fn location(&self) -> String {
        self.inner.take().await.location()
    }

    /// The generation this process writes the log at, while it writes it and
    /// the log accepts changes.
    /// [`Self::writer_generation`], for the transaction across datasets that
    /// holds this log's reservation.
    pub(super) async fn reserved_writer_generation(&self) -> Option<u64> {
        let inner = self.inner.take_reserved().await;
        match &inner.head {
            Head::Writer(writer) if inner.stop.is_none() => Some(writer.state().head.lease),
            _ => None,
        }
    }

    pub(super) async fn writer_generation(&self) -> Option<u64> {
        let inner = self.inner.take().await;
        match &inner.head {
            Head::Writer(writer) if inner.stop.is_none() => Some(writer.state().head.lease),
            _ => None,
        }
    }

    /// Take the log over as its writer at `generation`, its unit's lease
    /// generation, from the committed state. Its data writes stay closed: the
    /// unit opens them once every member is taken over. Returns whether this
    /// process did not write the log before.
    pub(super) async fn take_over_at(&self, generation: u64) -> CatalogResult<bool> {
        let mut inner = self.inner.take().await;
        let was_writer = matches!(inner.head, Head::Writer(_)) && inner.stop.is_none();
        self.data_writes.set(false);
        inner.become_writer(Some(generation)).await?;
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
        match inner.reload_committed().await {
            Ok(()) => {
                tracing::info!("{}", self.handed_over_message(holder));
            }
            Err(error) => {
                inner.stop = Some(Stop::Fenced);
                tracing::warn!("{} {error}", self.handed_over_message(holder));
            }
        }
    }

    /// How this log's owner is named in what it reports: its dataset, and
    /// the partition of a partition log.
    pub(super) fn subject(&self) -> String {
        match &self.partition {
            Some(partition) => format!("{} partition {partition}", subject(&self.name)),
            None => subject(&self.name),
        }
    }

    /// *Took over writing* for this log, resuming from `location`.
    pub(super) fn took_over_message(&self, location: &str) -> String {
        match &self.partition {
            Some(partition) => super::partition_took_over_message(&self.name, partition, location),
            None => super::took_over_message(&self.name, location),
        }
    }

    /// *Handed over writing* for this log, to `holder` when its lease names it.
    fn handed_over_message(&self, holder: Option<&str>) -> String {
        match &self.partition {
            Some(partition) => super::partition_handed_over_message(&self.name, partition, holder),
            None => super::handed_over_message(&self.name, holder),
        }
    }

    /// What this log reports when it stops writing at a commit boundary, for
    /// `to`, or for no instance in particular: a partition is handed back to
    /// whichever executor it is assigned to.
    fn handed_back_message(&self, to: Option<&str>) -> String {
        match (&self.partition, to) {
            (Some(partition), None) => super::partition_handed_back_message(&self.name, partition),
            _ => self.handed_over_message(to),
        }
    }

    /// Hand writing over at a commit boundary: stop data writes, commit the
    /// changes accepted so far, then follow the committed state as a replica.
    /// `to` is the instance taking over, when known.
    pub(super) async fn hand_over(&self, to: Option<&str>) {
        let mut inner = self.inner.take().await;
        if !matches!(inner.head, Head::Writer(_)) {
            drop(inner);
            self.forget_own_writer();
            return;
        }
        self.data_writes.set(false);
        self.name_writer(to.map(Arc::from));
        if let Err(error) = inner.flush().await {
            tracing::warn!(
                "{} could not save its latest changes before handing writing over, so the next writer resumes its source from the last saved change. Cause: {error}",
                self.subject()
            );
        }
        match inner.reload_committed().await {
            Ok(()) => tracing::info!("{}", self.handed_back_message(to)),
            Err(error) => {
                inner.stop = Some(Stop::Fenced);
                tracing::warn!("{} {error}", self.handed_back_message(to));
            }
        }
    }

    /// Record this log as a member of its unit, which renews the unit's lease
    /// from now on and opens its data writes once every member is written.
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
        let Some(generation) = unit.take_alone(&prefix).await? else {
            return Ok(false);
        };
        if let Err(error) = self.take_over_at(generation).await {
            unit.end_alone(self, &prefix).await;
            return Err(error);
        }
        // This operation writes this member alone even while another member
        // keeps the shared unit declined.
        self.name_writer(Some(Arc::from(unit.identity())));
        Ok(true)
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

    /// Take this log's unit again when its lease is free: this instance's
    /// Spicepod defines the dataset as its copy records it.
    pub(super) fn accept_lease(&self) {
        self.declined
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// This log's part of a transaction across datasets: commit its buffered
    /// changes, then a `Prepare` holding this participant's actions. Returns the
    /// footprint. The caller holds [`StateSlot::reserve`].
    pub(super) async fn prepare(
        &self,
        txn: &str,
        changes: &super::TransactionChanges<'_>,
    ) -> CatalogResult<Vec<String>> {
        let mut inner = self.inner.take_reserved().await;
        let mut batch = match changes {
            super::TransactionChanges::Publications(publications) => {
                inner.publication_actions(publications)?
            }
            super::TransactionChanges::Overwrites(overwrites) => {
                let mut batch = Vec::new();
                for overwrite in overwrites {
                    batch.extend(super::domain_catalog::overwrite_actions(overwrite)?);
                }
                batch
            }
        };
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

    /// Every table on this log: its id, its name, and the names its partitions'
    /// child tables may take (empty for a table with no partitions), so a child
    /// accepted when creating its registered children.
    pub(super) async fn tables(&self) -> Vec<(String, String, Vec<String>)> {
        self.inner.take().await.table_routes()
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

    /// Commit `actions` as a change made by a catalog method.
    pub(super) async fn commit_actions(&self, actions: Vec<Action>) -> CatalogResult<()> {
        if actions.is_empty() {
            return Ok(());
        }
        self.inner.take().await.commit(actions).await
    }

    /// Drop the buffered changes and stop the log; see `ObjectNativeCatalog::abandon_pending`.
    pub(super) async fn abandon_pending(&self) {
        self.inner.take().await.abandon_pending();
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

    /// The state for a read: as of the last change that returned, without
    /// waiting for one in progress ([`StateSlot::published`]). While nothing is
    /// published it waits for the state, and fails as the stopped log does.
    pub(super) async fn read(&self) -> CatalogResult<Arc<DatasetStateReader>> {
        if let Some(published) = self.inner.published() {
            return Ok(published);
        }
        // A returned lease of a log that serves reads holds the state it published.
        let inner = self.inner.take().await;
        match inner.stop {
            None | Some(Stop::Replica) => Ok(Arc::clone(&inner.reader)),
            Some(stop) => Err(inner.stopped(stop)),
        }
    }

    /// The state for a read that must include the writer's latest commit. A
    /// writer's published state does, so the read does not wait; a replica
    /// takes the state and follows the writer's commits first.
    async fn read_followed(&self) -> CatalogResult<Arc<DatasetStateReader>> {
        if let Some(published) = self.inner.published_by_writer() {
            return Ok(published);
        }
        Ok(Arc::clone(&self.take_followed().await?.reader))
    }

    /// The state, after following the writer's commits on a replica. Fails as
    /// the stopped log does.
    async fn take_followed(&self) -> CatalogResult<StateLease<'_>> {
        let mut inner = self.inner.take().await;
        if let Some(stop) = inner.stop
            && stop != Stop::Replica
        {
            return Err(inner.stopped(stop));
        }
        let served = inner.revision;
        inner.follow(served).await?;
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
        let unit = Self::unit_of(
            config,
            dataset,
            units.map(|units| units.unit_for(dataset, &prefix)),
        )?;
        Self::open_with_unit(store, prefix, config, immediate, anchor, dataset, unit).await
    }

    /// The write unit a log opened with `config` is written under: `unit`
    /// under [`Access::Leased`], and none otherwise.
    pub(super) fn unit_of(
        config: NativeCatalogConfig,
        dataset: &str,
        unit: Option<Arc<super::unit::UnitLease>>,
    ) -> CatalogResult<Option<Arc<super::unit::UnitLease>>> {
        match (config.access, unit) {
            (Access::Leased(_), Some(unit)) => Ok(Some(unit)),
            (Access::Leased(_), None) => Err(invalid(format!(
                "{} has a writer lease but no write unit",
                subject(dataset)
            ))),
            (Access::Writer | Access::Replica, _) => Ok(None),
        }
    }

    /// [`Self::open_with_config`], written under `unit` when it has one.
    /// # Errors
    /// Returns an error on invalid history, takeover conflict, or storage failure.
    pub(super) async fn open_with_unit(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: &str,
        unit: Option<Arc<super::unit::UnitLease>>,
    ) -> CatalogResult<Self> {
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
        if unit.as_ref().is_some_and(|unit| unit.taken_over_at_once()) {
            data_writes.mark_taken_over_at_once();
        }
        let opening = Inner::open(
            Arc::clone(&store),
            prefix.clone(),
            config,
            immediate,
            anchor.clone(),
            Arc::from(dataset),
            generation,
            None,
        )
        .await;
        let (inner, opened) = match opening {
            // The unit holds the lease but this log could not be taken over
            // (a store error, or a head a later writer moved past): open it as
            // a replica instead, so the dataset loads and serves what is
            // committed. The unit finds this member not written at its
            // generation at its next renewal and takes it over then.
            Err(error) if unit.is_some() && config.access == Access::Writer => {
                tracing::warn!(
                    "{} holds its writer lease but could not take the dataset over, so it keeps serving queries as a replica and retries. Cause: {error}",
                    subject(dataset)
                );
                config.access = Access::Replica;
                Inner::open(
                    store,
                    prefix,
                    config,
                    immediate,
                    anchor,
                    Arc::from(dataset),
                    None,
                    None,
                )
                .await?
            }
            opened => opened?,
        };
        let mut inner = inner;
        inner.data_writes = data_writes.clone();
        inner.retake = if unit.is_some() {
            super::Retake::ByLease
        } else {
            super::Retake::Reopen
        };
        Ok(Self {
            opened,
            folder: String::new(),
            data_writes,
            unit,
            name: Arc::from(dataset),
            partition: None,
            writer,
            declined: std::sync::atomic::AtomicBool::new(false),
            inner: Arc::new(StateSlot {
                available: Notify::new(),
                reserved: std::sync::atomic::AtomicBool::new(false),
                inner: Mutex::new(Some(inner)),
                published: arc_swap::ArcSwapOption::empty(),
                replica: std::sync::atomic::AtomicBool::new(false),
                replica_changes: std::sync::atomic::AtomicU64::new(0),
                routes: std::sync::OnceLock::new(),
                #[cfg(test)]
                before_load: Mutex::new(None),
                #[cfg(test)]
                between_role_and_state: Mutex::new(None),
                #[cfg(test)]
                after_writer_gate_open: Mutex::new(None),
            }),
        })
    }
}
pub(super) struct Replayed {
    pub(super) state: DatasetState,
    floor_state: DatasetState,
    since_floor: Vec<(u64, Vec<Record>)>,
}
pub(super) fn replay_state(opened: Opened) -> CatalogResult<Replayed> {
    let mut state = DatasetState::default();
    if let Some(root) = opened.checkpoint_root {
        state
            .apply(&Record::decode(root).map_err(invalid)?)
            .map_err(invalid)?;
    }
    let floor_state = state.clone();
    let mut since_floor = Vec::with_capacity(opened.records.len());
    for entry in opened.records {
        let mut records = Vec::new();
        for payload in Group::decode(entry.record.payload)
            .map_err(invalid)?
            .payloads
        {
            let record = Record::decode(payload).map_err(invalid)?;
            state.apply(&record).map_err(invalid)?;
            records.push(record);
        }
        since_floor.push((entry.commit, records));
    }
    if !state.unknown.is_empty() {
        return Err(invalid("unconverted actions in native catalog history"));
    }
    Ok(Replayed {
        state,
        floor_state,
        since_floor,
    })
}

impl Inner {
    /// [`Domain::tables`] of this state.
    pub(super) fn table_routes(&self) -> Vec<(String, String, Vec<String>)> {
        self.reader
            .state
            .tables
            .iter()
            .map(|(id, table)| {
                let accepted_names = if table.log_shape == proto::LogShape::Partition as i32 {
                    1
                } else {
                    2
                };
                let children = table
                    .partitions
                    .values()
                    .flat_map(|partition| {
                        crate::partition_naming::partition_child_candidate_names(
                            &table.name,
                            &partition.values,
                        )
                        .into_iter()
                        .take(accepted_names)
                    })
                    .collect();
                (id.clone(), table.name.clone(), children)
            })
            .collect()
    }

    /// Checkpoint at the newest sealed batch once enough batches are listed. The
    /// root is the floor state with every record up to that batch end applied.
    pub(super) async fn maybe_checkpoint(&mut self) -> CatalogResult<()> {
        let Head::Writer(writer) = &self.head else {
            return Ok(());
        };
        let head = &writer.state().head;
        let Some(&at) = head.batches.last() else {
            return Ok(());
        };
        let floor = head.floor.max(self.staged_checkpoint);
        let listed = head.batches.iter().filter(|&&end| end > floor).count();
        if at <= floor || listed < self.config.checkpoint_after_batches {
            return Ok(());
        }
        // Fold the records up to `at` into the floor state in place. They leave
        // `since_floor` even if the checkpoint does not land: the floor state now
        // holds them, and a later checkpoint is at `at` or past it.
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
        let root = cayenne_metastore_actions::state_as_root(&self.floor_state).encode_to_vec();
        self.writer_mut()?
            .publish_checkpoint(at, root.into())
            .await
            .map_err(invalid)?;
        self.staged_checkpoint = at;
        self.collect();
        Ok(())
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
    pub(super) fn check_snapshot(&self, id: &str, expected: &str) -> CatalogResult<()> {
        let current = &self.table(id)?.current_snapshot_id;
        if current != expected {
            return Err(CatalogError::SnapshotReplaced {
                table_id: id.to_string(),
                replaced: expected.to_string(),
                current: current.clone(),
            });
        }
        Ok(())
    }
    pub(super) async fn blob(&self, bytes: &[u8]) -> CatalogResult<ObjRef> {
        // A log that accepts no change could never commit a reference to the
        // blob, so it does not upload one: a replica writes nothing.
        self.ensure_accepting()?;
        self.blobs().put(bytes).await
    }

    /// Where this log's blobs are stored, for uploads made without its state.
    pub(super) fn blobs(&self) -> Blobs {
        Blobs {
            store: Arc::clone(&self.reader.store),
            prefix: self.reader.prefix.clone(),
        }
    }

    /// The action that sets `stats`, with its blobs stored.
    pub(super) async fn table_stats_action(
        &self,
        stats: &TableStatistics,
    ) -> CatalogResult<Action> {
        let blob = self.blob(&stats.statistics_blob).await?;
        let ndv = match &stats.ndv_sketches {
            Some(bytes) => Some(self.blob(bytes).await?),
            None => None,
        };
        Ok(table_stats_action(stats, blob, ndv))
    }

    pub(super) async fn commit(&mut self, actions: Vec<Action>) -> CatalogResult<()> {
        self.ensure_accepting()?;
        let mut actions = actions;
        self.stamp(&mut actions);
        let record = Record {
            committed_unix_ms: 0,
            actions,
        };
        // Applied without a copy of the state. A refused record is a guard this
        // catalog's own checks should have caught, and leaves the state partly
        // changed, so the log stops until the process restarts.
        self.revision += 1;
        if let Err(error) = self.apply_record(&record, false) {
            self.stop = Some(Stop::Refused);
            let message = refused_change_message(&self.dataset, &error.to_string());
            tracing::error!("{message}");
            return Err(CatalogError::InvalidOperationNoSource { message });
        }
        self.buffer(record).await
    }

    /// Apply `record` to the state, copying it first while it is published for
    /// reads. With `restore`, a refused record leaves the state as it was;
    /// without, it leaves it partly changed.
    pub(super) fn apply_record(
        &mut self,
        record: &Record,
        restore: bool,
    ) -> cayenne_metastore_actions::state::Result<()> {
        let reader = Arc::make_mut(&mut self.reader);
        if restore {
            reader.apply(record)
        } else {
            reader.apply_in_place(record)
        }
    }

    /// Replace the state with `state`, read back from the log.
    fn replace_state(&mut self, state: DatasetState) {
        self.reader = Arc::new(
            DatasetStateReader::from_state(
                state,
                Arc::clone(&self.reader.store),
                self.reader.prefix.clone(),
            )
            .with_anchor(self.reader.anchor.clone()),
        );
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
            .map(|((_, name), value)| {
                let bytes: [u8; 8] = value.as_slice().try_into().map_err(|_| {
                    invalid(format!("counter '{name}' under '{key}' is not 8 bytes"))
                })?;
                Ok((name.clone(), i64::from_be_bytes(bytes)))
            })
            .collect()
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
        let mut highest = std::collections::BTreeMap::<&str, i64>::new();
        for (name, count) in counters {
            if name.is_empty() {
                return Err(invalid(format!("a counter under '{key}' has no name")));
            }
            let entry = highest.entry(name.as_str()).or_insert(*count);
            *entry = (*entry).max(*count);
        }
        let mut inner = self.inner.take().await;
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
        for (name, count) in highest {
            let stored = inner
                .reader
                .state
                .positions
                .get(&(key.to_string(), name.to_string()))
                .and_then(|bytes| <[u8; 8]>::try_from(bytes.as_slice()).ok())
                .map(i64::from_be_bytes);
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
        if actions.is_empty() && inner.stop.is_none() {
            return Ok(());
        }
        inner.commit(actions).await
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
        if !matches!(inner.head, Head::Writer(_)) {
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

    pub(crate) async fn create_identified(
        &self,
        options: CreateTableOptions,
        id: String,
        snapshot: String,
    ) -> CatalogResult<String> {
        self.create_identified_with_shape(options, id, snapshot, proto::LogShape::Dataset)
            .await
    }

    pub(super) async fn create_identified_with_shape(
        &self,
        mut options: CreateTableOptions,
        id: String,
        snapshot: String,
        shape: proto::LogShape,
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
        if !crate::is_object_store_path(&options.base_path) && !options.vortex_config.memory_mode {
            let table_root = std::path::PathBuf::from(&options.base_path).join(&id);
            tokio::fs::create_dir_all(table_root.join(&snapshot)).await?;
            tokio::task::spawn_blocking(move || {
                std::fs::File::open(table_root).and_then(|file| file.sync_all())
            })
            .await??;
        }
        let schema = crate::cayenne_catalog::serialize_schema_ipc_base64(options.schema.as_ref())?;
        let schema = Some(inner.blob(schema.as_bytes()).await?);
        let primary_key_json = if options.primary_key.is_empty() {
            None
        } else {
            Some(serde_json::to_string(&options.primary_key).map_err(invalid)?)
        };
        let vortex_config_json =
            Some(serde_json::to_string(&options.vortex_config).map_err(invalid)?);
        let (path, path_is_relative) =
            state_reader::stored_path(inner.reader.anchor.as_deref(), &options.base_path);
        inner
            .commit(vec![Action::new(Kind::CreateTable(proto::CreateTable {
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
                log_shape: shape as i32,
            }))])
            .await?;
        Ok(id)
    }
    pub(super) async fn persist_schema(
        &self,
        table_id: &str,
        schema: &SchemaRef,
        drop_statistics: bool,
    ) -> CatalogResult<()> {
        let mut inner = self.inner.take().await;
        if !inner.reader.state.tables.contains_key(table_id) {
            return Ok(());
        }
        let schema = crate::cayenne_catalog::serialize_schema_ipc_base64(schema.as_ref())?;
        let reference = inner.blob(schema.as_bytes()).await?;
        let mut batch = vec![Action::new(Kind::SetSchema(proto::SetSchema {
            table_id: table_id.to_string(),
            schema: Some(reference),
        }))];
        if drop_statistics {
            batch.extend([
                actions::clear_table_stats(table_id),
                actions::remove_file_stats(table_id, proto::Select::All, &[]),
                Action::new(Kind::ClearColdStats(actions::table(table_id))),
            ]);
        }
        inner.commit(batch).await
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
        if !matches!(self.head, Head::Writer(_)) {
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
            let context = EvolutionContext {
                constraint_columns: &stored.primary_key,
            };
            if let SchemaEvolution::Widening(plan) =
                classify(&stored.schema, &options.schema, &context)
                && options.vortex_config.schema_evolution.allows(&plan)
            {
                let schema = crate::cayenne_catalog::serialize_schema_ipc_base64(
                    plan.evolved_schema.as_ref(),
                )?;
                let schema = self.blob(schema.as_bytes()).await?;
                batch.push(Action::new(Kind::SetSchema(proto::SetSchema {
                    table_id: stored.table_id.clone(),
                    schema: Some(schema),
                })));
                if plan.reinterprets_stored_bounds() {
                    batch.extend([
                        actions::clear_table_stats(&stored.table_id),
                        actions::remove_file_stats(&stored.table_id, proto::Select::All, &[]),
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
/// the registry's log is `<root>/catalog`, a dataset's `<root>/datasets/<folder>`,
/// and a partition's `<root>/datasets/<folder>/partitions/<id>`.
fn transactions_beside(prefix: &Path, registry: bool) -> Path {
    let mut parts: Vec<_> = prefix.parts().collect();
    parts.pop();
    if !registry {
        if parts
            .last()
            .is_some_and(|part| part.as_ref() == "partitions")
        {
            parts.pop();
            parts.pop();
        }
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
    #[expect(
        clippy::too_many_arguments,
        reason = "the log's identity, its tuning and how it is taken over"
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
    ) -> CatalogResult<(Self, OpenSummary)> {
        let (reader, opened) = Reader::open(Arc::clone(&store), prefix.clone())
            .await
            .map_err(invalid)?;
        let mut replayed = replay_state(opened)?;
        if config.access == Access::Replica {
            let lease = reader.state().head.lease;
            return Ok(Self::assemble(
                store,
                prefix,
                config,
                immediate,
                anchor,
                dataset,
                (Head::Replica(Box::new(reader)), lease, replayed),
            ));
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
        // rebuild from that fenced head before acknowledging the open.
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
            replayed = replay_state(opened)?;
        }
        let (mut inner, summary) = Self::assemble(
            store,
            prefix,
            config,
            immediate,
            anchor,
            dataset,
            (Head::Writer(Box::new(writer)), generation, replayed),
        );
        // Every open as the writer takes the log over at a new generation,
        // which refuses its previous writer's `Resolve`; only a reopen of this
        // process's own log (`held`) continues at the generation it wrote.
        // Settling here, once, covers a takeover by any path: a catalog open,
        // a partition log's first open under its writer lease, or a renewal.
        if held.is_none() {
            inner.resolve_decided_transactions(true).await?;
        }
        Ok((inner, summary))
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
                self.reload_committed().await?;
                tracing::info!(
                    "{} read its state back after an unconfirmed change, and resumes writing once its writer lease takes it over again.",
                    subject(&self.dataset)
                );
                Ok(())
            }
            Some(Stop::Unresolved) => {
                let held = self.writer()?.state().head.lease;
                let reopened = Self::open(
                    Arc::clone(&self.reader.store),
                    self.reader.prefix.clone(),
                    self.config,
                    self.immediate,
                    self.reader.anchor.clone(),
                    Arc::clone(&self.dataset),
                    None,
                    Some(held),
                )
                .await;
                match reopened {
                    Ok((mut reopened, _)) => {
                        reopened.data_writes = self.data_writes.clone();
                        reopened.retake = self.retake;
                        // Changes buffered but never committed were never
                        // acknowledged; the reopened state is what committed.
                        self.data_writes.note_state_replaced();
                        *self = reopened;
                        self.resolve_decided_transactions(false).await?;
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
                        self.reload_committed().await
                    }
                    Err(error) => Err(error),
                }
            }
            Some(Stop::Fenced) => self.reload_committed().await,
            _ => Ok(()),
        }
    }
    /// Apply the recorded outcome of every transaction across datasets the
    /// reopened log holds prepared, as opening the catalog does: a `Resolve`
    /// that did not land (its commit's outcome was unknown) would otherwise keep
    /// the transaction's tables reserved until a restart.
    ///
    /// A transaction with no recorded outcome is left to its coordinator when
    /// the log was reopened at the generation it was written under. With
    /// `taken_over` ([`Self::open`] as the writer, however the log is taken
    /// over), this process just took the log over at a new generation,
    /// which refuses the coordinator's `Resolve` here, so nobody else can
    /// resolve it: it records an abort unless a decision is recorded by then
    /// (create-if-absent, so the coordinator's commit and this abort cannot both
    /// stand) and applies the transaction's one outcome. It aborts at once
    /// rather than at the intent's deadline: the coordinator can no longer
    /// write this participant's `Resolve`, so waiting only delays the same
    /// outcome and keeps the log's tables reserved meanwhile, and a coordinator
    /// that crashed is covered without a timer. Each participant taken over
    /// settles itself this way, and a coordinator that restarts resolves the
    /// logs it writes, so every participant is resolved.
    async fn resolve_decided_transactions(&mut self, taken_over: bool) -> CatalogResult<()> {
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
            let commit = match super::transactions::read_decision(
                &self.reader.store,
                &transactions,
                &txn,
            )
            .await?
            {
                Some(commit) => commit,
                None if taken_over => {
                    super::transactions::abort_unless_decided(
                        &self.reader.store,
                        &transactions,
                        &txn,
                    )
                    .await?
                    .ok_or_else(|| {
                        invalid(format!(
                            "transaction {txn} is prepared on the dataset log '{}' but its records under `transactions/` are gone, so its outcome is unknown",
                            self.reader.prefix
                        ))
                    })?
                }
                None => continue,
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
    /// over: a fenced log's reads then show only what committed.
    pub(super) async fn reload_committed(&mut self) -> CatalogResult<()> {
        // Another instance writes the log: send no further data write, then
        // follow its commits from what is committed now.
        self.data_writes.set(false);
        self.reread_as_replica().await?;
        self.pending.clear();
        self.stop = Some(Stop::Replica);
        self.config.access = Access::Replica;
        Ok(())
    }

    /// Take the log over as its writer at `generation` (the head's next when
    /// `None`): the same open a writer does at startup, which raises the
    /// head's generation so the previous writer's next commit fails, then
    /// replays what committed. Data writes stay as they are; whoever holds the
    /// writer lease opens them.
    async fn become_writer(&mut self, generation: Option<u64>) -> CatalogResult<()> {
        let mut config = self.config;
        config.access = Access::Writer;
        let (writer, _) = Self::open(
            Arc::clone(&self.reader.store),
            self.reader.prefix.clone(),
            config,
            self.immediate,
            self.reader.anchor.clone(),
            Arc::clone(&self.dataset),
            generation,
            None,
        )
        .await?;
        let mut writer = writer;
        writer.data_writes = self.data_writes.clone();
        writer.retake = self.retake;
        writer.revision = self.revision + 1;
        self.data_writes.note_state_replaced();
        *self = writer;
        Ok(())
    }
    /// The error a caller gets from a log stopped for `stop`.
    fn stopped(&self, stop: Stop) -> CatalogError {
        let message = match stop {
            Stop::Unresolved => format!(
                "{} is reading its state back after a change whose outcome is unknown, so it accepts no change until that finishes; retry shortly.",
                subject(&self.dataset)
            ),
            Stop::Fenced => fenced_message(&self.dataset),
            Stop::Refused => refused_change_message(&self.dataset, "see the earlier error"),
            Stop::Replica => replica_change_message(&self.dataset),
        };
        CatalogError::InvalidOperationNoSource { message }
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
    /// Store `bytes`, returning the reference a record names them by.
    pub(super) async fn put(&self, bytes: &[u8]) -> CatalogResult<ObjRef> {
        let reference = ObjRef::of(bytes);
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
        Ok(reference)
    }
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
        } = replayed;
        let opened = OpenSummary {
            replayed: since_floor.len(),
            lease,
        };
        let stop = match head {
            Head::Writer(_) => None,
            Head::Replica(_) => Some(Stop::Replica),
        };
        (
            Self {
                collector: Arc::new(tokio::sync::Mutex::new(Collector::new(
                    Arc::clone(&store),
                    prefix.clone(),
                    config.retain_below_floor,
                ))),
                reader: Arc::new(
                    DatasetStateReader::from_state(state, store, prefix).with_anchor(anchor),
                ),
                head,
                revision: 0,
                followed_revisions: std::collections::VecDeque::new(),
                reread: false,
                data_writes: crate::catalog::DataWriteGate::closed(),
                stop,
                recovering: false,
                retake: super::Retake::Reopen,
                dataset,
                config,
                floor_state,
                since_floor,
                staged_checkpoint: 0,
                pending: Vec::new(),
                immediate,
                served_ahead: std::collections::BTreeSet::new(),
                shown: super::Shown::default(),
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

    /// The head writer, which only the instance that writes the log has.
    pub(super) fn writer(&self) -> CatalogResult<&Writer> {
        match &self.head {
            Head::Writer(writer) => Ok(writer),
            Head::Replica(_) => Err(replica_error(&self.dataset)),
        }
    }

    pub(super) fn writer_mut(&mut self) -> CatalogResult<&mut Writer> {
        match &mut self.head {
            Head::Writer(writer) => Ok(writer),
            Head::Replica(_) => Err(replica_error(&self.dataset)),
        }
    }

    /// On a replica, apply the commits the writer made since this log last
    /// read its head: one conditional GET when nothing changed. On the writer
    /// of a dataset log in the partition-log shape, take in the partitions
    /// other executors registered since ([`Self::follow_appended`]). Returns
    /// the log's revision afterwards, and when the writer built the oldest
    /// record after revision `served` to commit it. The writer's own state is
    /// current while its data-write gate is open; once the gate has closed, see
    /// [`Self::confirm_writer_current`].
    pub(super) async fn follow(
        &mut self,
        served: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        if matches!(self.head, Head::Writer(_)) {
            // Registrations appended under this writer's lease advance the
            // head it observed, so they are taken in before the head is
            // checked for a takeover.
            self.follow_appended().await?;
            return self.confirm_writer_current(served).await;
        }
        let Head::Replica(reader) = &mut self.head else {
            return Ok(self.followed(served));
        };
        let poll = if self.reread {
            Poll::Reopen
        } else {
            reader.poll().await.map_err(super::read_failure)?
        };
        match poll {
            Poll::Unchanged => {}
            Poll::Records(entries) => self.follow_records(entries)?,
            Poll::Reopen => {
                // The writer checkpointed past this replica's cursor and the
                // records in between may be collected, or a batch failed to
                // apply after changing part of the state: read the log again.
                self.reread_as_replica().await?;
                self.reread = false;
            }
        }
        Ok(self.followed(served))
    }

    /// A writer's state is current while its data-write gate is open, on a log
    /// no other instance takes over before the gate closes, a margin ahead of
    /// the lease. Otherwise another instance may have taken over and committed:
    /// once the gate has closed (the lease lapsed before a renewal, or was
    /// handed back), and at any time on a log taken over at once (a partition
    /// the scheduler assigned to another instance, which takes it without
    /// waiting for this instance's next renewal). The writer then reads the
    /// shared head: unchanged, its state is still current; changed, it closes
    /// its writes, reads what committed and serves it as a replica until it
    /// holds the lease again. A head it cannot read fails the query rather
    /// than answer from a state it could not confirm.
    async fn confirm_writer_current(
        &mut self,
        served: u64,
    ) -> CatalogResult<crate::catalog::FollowedCommits> {
        let Head::Writer(writer) = &self.head else {
            return Ok(self.followed(served));
        };
        if self.data_writes.allows() && !self.data_writes.confirms_reads() {
            return Ok(self.followed(served));
        }
        let Some(head) = writer.changed_head().await.map_err(super::read_failure)? else {
            return Ok(self.followed(served));
        };
        let taken_over = head.lease > writer.state().head.lease;
        self.reload_committed().await?;
        if taken_over {
            tracing::info!("{}", super::handed_over_message(&self.dataset, None));
        }
        Ok(self.followed(served))
    }

    /// When the writer built the oldest of `entries` to commit it, among records
    /// whose writers recorded that time.
    fn oldest_committed(entries: &[object_store_occ::headlog::RecordWithCommit]) -> Option<u64> {
        let mut oldest = None;
        for entry in entries {
            for payload in Group::decode(entry.record.payload.clone()).ok()?.payloads {
                let record = Record::decode(payload).ok()?;
                if record.committed_unix_ms > 0 {
                    oldest = Some(oldest.map_or(record.committed_unix_ms, |ms: u64| {
                        ms.min(record.committed_unix_ms)
                    }));
                }
            }
        }
        oldest
    }

    /// Remember when the writer built the current revision's oldest record to
    /// commit it, at `oldest_ms`.
    fn note_followed_revision(&mut self, oldest_ms: u64) {
        if self.followed_revisions.len() >= super::FOLLOWED_REVISIONS_KEPT {
            self.followed_revisions.pop_front();
        }
        self.followed_revisions
            .push_back((self.revision, oldest_ms));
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
                .or_else(|| self.followed_revisions.back())
                .map(|(_, ms)| *ms)
        };
        crate::catalog::FollowedCommits {
            revision: self.revision,
            oldest_unserved_ms,
        }
    }

    /// Apply a batch of records followed from the writer and publish the
    /// result. A batch that fails to apply leaves the log to be read again.
    pub(super) fn follow_records(
        &mut self,
        entries: Vec<object_store_occ::headlog::RecordWithCommit>,
    ) -> CatalogResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let oldest = Self::oldest_committed(&entries).or_else(|| match &self.head {
            Head::Replica(reader) => Some(reader.published_ms()),
            Head::Writer(_) => None,
        });
        self.revision += 1;
        if let Some(oldest) = oldest {
            self.note_followed_revision(oldest);
        }
        // Applied to a copy, so the state published for reads holds either
        // none of the batch or all of it.
        let mut reader = DatasetStateReader::clone(&self.reader);
        if let Err(error) = Self::apply_followed(
            &mut reader,
            &mut self.served_ahead,
            &mut self.shown,
            entries,
        ) {
            self.reread = true;
            return Err(error);
        }
        self.reader = Arc::new(reader);
        Ok(())
    }

    /// Whether other processes append to this log under its writer's lease:
    /// a dataset log in the partition-log shape, where the executors that
    /// write its partitions register them.
    fn takes_appends(&self) -> bool {
        self.reader
            .state
            .tables
            .values()
            .any(|table| table.log_shape == proto::LogShape::Partition as i32)
    }

    /// On this log's writer, take in what other executors appended to its head
    /// since this writer last observed it: one conditional GET when nothing
    /// changed, and only on a log that takes appends, with nothing buffered (a
    /// flush takes them in when it commits on top of them). Each appended
    /// record only registers partitions, which commutes with what this writer
    /// committed; a head taken over by a later writer fences this one.
    async fn follow_appended(&mut self) -> CatalogResult<u64> {
        if self.stop.is_some() || !self.pending.is_empty() || !self.takes_appends() {
            return Ok(self.revision);
        }
        let polled = self.writer_mut()?.poll_appended().await.map_err(invalid)?;
        let entries = match polled {
            object_store_occ::headlog::Appended::Unchanged => return Ok(self.revision),
            object_store_occ::headlog::Appended::Fenced { .. } => {
                tracing::info!("{}", fenced_message(&self.dataset));
                self.stop = Some(Stop::Fenced);
                self.reload_committed().await?;
                return Ok(self.revision);
            }
            object_store_occ::headlog::Appended::Records(entries) => entries,
        };
        // The writer now commits on top of these records: one this state
        // cannot take leaves the log to be read back before it writes again.
        match self.take_appended(entries) {
            Ok(()) => Ok(self.revision),
            Err(error) => {
                self.stop = Some(Stop::Unresolved);
                Err(error)
            }
        }
    }

    /// Apply the records [`Self::follow_appended`] read, in commit order.
    pub(super) fn take_appended(
        &mut self,
        entries: Vec<object_store_occ::headlog::RecordWithCommit>,
    ) -> CatalogResult<()> {
        let mut taken = Vec::with_capacity(entries.len());
        for entry in entries {
            let mut records = Vec::new();
            for payload in Group::decode(entry.record.payload)
                .map_err(invalid)?
                .payloads
            {
                records.push(Record::decode(payload).map_err(invalid)?);
            }
            taken.push((entry.commit, records));
        }
        let registrations_only = taken.iter().flat_map(|(_, records)| records).all(|record| {
            record
                .actions
                .iter()
                .all(|action| matches!(action.kind, Some(Kind::AddPartition(_))))
        });
        if !registrations_only {
            // Only this writer commits anything else under its lease.
            return Err(invalid(format!(
                "{} found a change it did not make under its own writer lease, so it reads its state back and accepts no change until that finishes",
                subject(&self.dataset)
            )));
        }
        if taken.is_empty() {
            return Ok(());
        }
        self.revision += 1;
        // Applied to a copy, so the state published for reads holds either
        // none of the registrations or all of them.
        let mut reader = DatasetStateReader::clone(&self.reader);
        let mut followed = Vec::with_capacity(taken.len());
        for (commit, records) in taken {
            for record in &records {
                reader.apply(record).map_err(invalid)?;
            }
            followed.push((commit, records));
        }
        self.reader = Arc::new(reader);
        self.since_floor.extend(followed);
        Ok(())
    }

    /// Read the committed log again from its head and follow it from there as
    /// a replica.
    async fn reread_as_replica(&mut self) -> CatalogResult<()> {
        let (reader, opened) =
            Reader::open(Arc::clone(&self.reader.store), self.reader.prefix.clone())
                .await
                .map_err(super::read_failure)?;
        // The records after the floor carry their commit times. Commits folded
        // into the checkpoint are older, so a lag measured from these is a
        // lower bound.
        let oldest =
            Self::oldest_committed(&opened.records).unwrap_or_else(|| reader.published_ms());
        let replayed = replay_state(opened)?;
        self.data_writes.note_state_replaced();
        self.replace_state(replayed.state);
        self.revision += 1;
        self.note_followed_revision(oldest);
        self.floor_state = replayed.floor_state;
        self.since_floor = replayed.since_floor;
        self.head = Head::Replica(Box::new(reader));
        // The state is the log's own again: what was served ahead of a
        // `Resolve` is served again once the catalog finds its decision.
        self.served_ahead.clear();
        self.shown.reread = true;
        Ok(())
    }

    /// Apply records followed from the writer, in order. A `Resolve` of a
    /// transaction served ahead is dropped, since its actions already apply;
    /// one that commits another transaction is noted in `shown`.
    fn apply_followed(
        reader: &mut DatasetStateReader,
        served_ahead: &mut std::collections::BTreeSet<String>,
        shown: &mut super::Shown,
        entries: Vec<object_store_occ::headlog::RecordWithCommit>,
    ) -> CatalogResult<()> {
        for entry in entries {
            for payload in Group::decode(entry.record.payload)
                .map_err(invalid)?
                .payloads
            {
                let mut record = Record::decode(payload).map_err(invalid)?;
                let mut aborted_ahead = None;
                record.actions.retain(|action| match &action.kind {
                    Some(Kind::Resolve(resolve)) if served_ahead.remove(&resolve.txn) => {
                        if !resolve.commit {
                            aborted_ahead = Some(resolve.txn.clone());
                        }
                        false
                    }
                    Some(Kind::Resolve(resolve)) => {
                        shown.resolved |= resolve.commit;
                        true
                    }
                    _ => true,
                });
                if let Some(txn) = aborted_ahead {
                    return Err(invalid(format!(
                        "transaction {txn} was served as committed from its decision, but its log resolves it as aborted"
                    )));
                }
                if record.actions.is_empty() {
                    continue;
                }
                reader.apply(&record).map_err(invalid)?;
            }
        }
        Ok(())
    }

    /// What following changed in the transactions across logs this replica
    /// shows since the last call, and the transactions it holds prepared and
    /// unresolved.
    pub(super) fn take_shown(&mut self) -> (super::Shown, Vec<String>) {
        let unresolved = self.reader.state.prepared.keys().cloned().collect();
        (std::mem::take(&mut self.shown), unresolved)
    }

    /// Serve the prepared actions of `txn`, whose decision committed, before
    /// this replica follows its `Resolve`.
    pub(super) fn serve_committed(&mut self, txn: &str) -> CatalogResult<()> {
        let Some(prepared) = self.reader.state.prepared.get(txn) else {
            return Ok(());
        };
        let record = Record {
            committed_unix_ms: 0,
            actions: vec![Action::new(Kind::Resolve(proto::Resolve {
                txn: txn.to_string(),
                footprint: prepared.footprint.iter().cloned().collect(),
                commit: true,
            }))],
        };
        self.apply_record(&record, true).map_err(invalid)?;
        self.served_ahead.insert(txn.to_string());
        self.revision += 1;
        Ok(())
    }

    /// Where this log's transactions across logs keep their records.
    pub(super) fn transactions(&self) -> Path {
        transactions_beside(&self.reader.prefix, self.dataset.is_empty())
    }

    /// Whether this instance follows the log rather than writes it.
    pub(super) fn is_replica(&self) -> bool {
        matches!(self.head, Head::Replica(_))
    }
}

fn replica_error(dataset: &str) -> CatalogError {
    CatalogError::InvalidOperationNoSource {
        message: replica_change_message(dataset),
    }
}

#[cfg(test)]
mod tests {
    use super::super::unit::Units;
    use super::super::{LeaseSettings, WriteUnits};
    use super::{Access, Arc, DatasetStateReader, Domain, NativeCatalogConfig};
    use object_store::{ObjectStore, memory::InMemory, path::Path};
    use parking_lot::Mutex;

    const KEY: &str = "cdc-checkpoint";
    const REPLICA_VALUE: &[u8] = b"replica-state";
    const LATEST_VALUE: &[u8] = b"log-latest";
    const DATASET: &str = "orders";

    fn settings(identity: &'static str) -> LeaseSettings {
        LeaseSettings {
            duration: std::time::Duration::from_secs(60),
            identity: Some(identity),
        }
    }

    fn leased_config(identity: &'static str) -> NativeCatalogConfig {
        NativeCatalogConfig {
            access: Access::Leased(settings(identity)),
            ..NativeCatalogConfig::default()
        }
    }

    fn units(store: &Arc<dyn ObjectStore>, identity: &'static str) -> Arc<Units> {
        Units::new(
            Arc::clone(store),
            Path::from("leases"),
            settings(identity),
            WriteUnits::default(),
        )
    }

    fn value(reader: &DatasetStateReader) -> Option<Vec<u8>> {
        reader
            .state
            .positions
            .get(&(KEY.to_string(), String::new()))
            .cloned()
    }

    /// The two instances' write units, kept alive while the test runs: a unit
    /// whose instance shut down takes nothing over.
    struct Instances {
        replica: Arc<Domain>,
        _units: [Arc<Units>; 2],
        _writer: Arc<Domain>,
    }

    /// A replica whose writer handed its lease back after committing
    /// [`LATEST_VALUE`], while the replica still publishes [`REPLICA_VALUE`].
    async fn replica_ready_to_take_over() -> Instances {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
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
                DATASET,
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
                DATASET,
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
            .hand_over(None)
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
        assert!(
            replica.writer_generation().await.is_some(),
            "the replica took the log over"
        );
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
}
