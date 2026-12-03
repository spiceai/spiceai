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
    Access, Domain, Head, Inner, NativeCatalogConfig, OpenSummary, Stop, ValueChange, WriterLease,
    fenced_message, invalid, refused_change_message, replica_change_message,
    slot::{StateLease, StateSlot},
    subject,
};
use crate::{
    catalog::{CatalogError, CatalogResult},
    metadata::{CreateTableOptions, TableStatistics},
};
use arrow_schema::SchemaRef;
use cayenne_metastore_actions::{Action, DatasetState, Kind, ObjRef, Record, proto};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use object_store_occ::headlog::{Collector, Group, HeadLog, Opened, Outcome, Poll, Reader, Writer};
use parking_lot::Mutex;
use prost::Message;
use std::sync::Arc;
use tokio::sync::Notify;

/// What [`WriterLease::acquire`] found this instance may do with a log.
pub(super) enum LeaseRole {
    /// It holds the writer lease until `valid_until` unless it renews it.
    /// `continuous` when this process renewed a lease it already held; a
    /// lease it created or took over may have lapsed, and been held by
    /// another instance, since this process last wrote the log.
    Holder {
        valid_until: std::time::Instant,
        continuous: bool,
    },
    /// Another instance, `holder` when the lease names it, holds a live one.
    Standby { holder: Option<String> },
}

impl WriterLease {
    fn new(
        store: &Arc<dyn ObjectStore>,
        prefix: &Path,
        settings: super::LeaseSettings,
        dataset: &str,
    ) -> Self {
        let identity: Arc<str> = Arc::from(
            settings
                .identity
                .unwrap_or_else(util::instance_id::instance_id),
        );
        let holder =
            object_store_occ::lease::Holder::new(identity, uuid::Uuid::now_v7().to_string());
        Self {
            lease: object_store_occ::lease::Lease::new(holder, settings.duration),
            path: super::WriteUnit::Dataset.lease_path(prefix),
            store: Arc::clone(store),
            dataset: Arc::from(dataset),
            declined: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Create, renew or take over the lease, or stand by while another
    /// instance holds a live one. The lease generation only counts holders;
    /// the generation in the head is what fences a former writer.
    async fn acquire(&self) -> CatalogResult<LeaseRole> {
        let dataset = self.dataset.as_ref();
        // Another instance judges the lease lapsed only once the version this
        // call writes has stayed unchanged for the lease's duration since it
        // received it, which is after this call started.
        let started = std::time::Instant::now();
        let role = self
            .lease
            .acquire(
                self.store.as_ref(),
                &self.path,
                &object_store_occ::ConflictRetry::default(),
                |previous| async move {
                    Ok::<_, std::convert::Infallible>(object_store_occ::lease::next_generation(
                        previous,
                    ))
                },
            )
            .await
            .map_err(|error| {
                invalid(format!(
                    "{} could not read or write its writer lease: {error}",
                    subject(dataset)
                ))
            })?;
        Ok(match role {
            object_store_occ::lease::Role::Holder { acquired, .. } => LeaseRole::Holder {
                valid_until: started + self.lease.duration(),
                continuous: acquired
                    == object_store_occ::lease::Acquired::Renewed {
                        by_other_process: false,
                    },
            },
            object_store_occ::lease::Role::Standby { holder, .. } => LeaseRole::Standby { holder },
            object_store_occ::lease::Role::Unsupported => {
                return Err(invalid(format!(
                    "{} cannot hold a writer lease, because its location does not support conditional writes",
                    subject(dataset)
                )));
            }
        })
    }

    /// Hand the lease back, so another instance takes over without waiting
    /// for it to lapse.
    async fn release(&self) {
        if let Err(error) = self.lease.release(self.store.as_ref(), &self.path).await {
            tracing::debug!("Failed to hand back writer lease {}: {error}", self.path);
        }
    }

    fn renew_every(&self) -> std::time::Duration {
        self.lease.duration() / 3
    }
}

impl Domain {
    /// Renew this log's writer lease, or watch another instance's: take over
    /// as writer once it lapses or is handed back, and become a replica when
    /// another instance took it. Returns whether the log has a lease to keep.
    pub(super) async fn keep_lease(&self) -> bool {
        let Some(lease) = &self.lease else {
            return false;
        };
        if lease.declined.load(std::sync::atomic::Ordering::Acquire) {
            return true;
        }
        // The lease is read and written without the log's state: a slow lease
        // request delays no query or commit.
        let role = match lease.acquire().await {
            Ok(role) => role,
            Err(error) => {
                // The gate closes at the lease's deadline by itself, so a
                // writer that cannot renew sends no data write once another
                // instance could take over; its commits are fenced by the head.
                tracing::warn!("{error}");
                return true;
            }
        };
        let dataset = &lease.dataset;
        // Declined while the request was in flight: hand back what it acquired
        // rather than become the writer of a copy this instance does not serve.
        if lease.declined.load(std::sync::atomic::Ordering::Acquire) {
            if matches!(role, LeaseRole::Holder { .. }) {
                self.data_writes.set(false);
                lease.release().await;
            }
            return true;
        }
        match role {
            LeaseRole::Holder {
                valid_until,
                continuous,
            } => {
                // A lease this process did not hold throughout may have been
                // held by another instance meanwhile: close the gate before the
                // new deadline could reopen the tables bound to its current
                // generation, which were seeded before that instance wrote.
                if !continuous {
                    self.data_writes.set(false);
                }
                self.data_writes.hold_until(valid_until);
                if continuous && self.data_writes.allows() {
                    return true;
                }
                let mut inner = self.inner.take().await;
                // A lease this process did not hold throughout, or a gate a
                // failed takeover left closed: write on only from the
                // committed state, under a head generation of its own.
                let took_over = matches!(inner.head, Head::Replica(_)) || !continuous;
                if matches!(inner.head, Head::Writer(_)) {
                    self.data_writes.set(false);
                }
                let became_writer = match inner.become_writer().await {
                    Ok(()) if took_over => {
                        tracing::info!("{}", super::took_over_message(dataset, &inner.location()));
                        true
                    }
                    Ok(()) => true,
                    Err(error) => {
                        tracing::warn!(
                            "{} holds its writer lease but could not take the dataset over, so it keeps serving queries as a replica and retries. Cause: {error}",
                            subject(dataset)
                        );
                        false
                    }
                };
                // Publish the writer state before tables may send writes based on it.
                drop(inner);
                if became_writer {
                    self.data_writes.set(true);
                }
                #[cfg(test)]
                if became_writer && let Some(hook) = self.inner.after_writer_gate_open.lock().take()
                {
                    hook(&self.inner);
                }
            }
            LeaseRole::Standby { holder } => {
                let mut inner = self.inner.take().await;
                if !matches!(inner.head, Head::Writer(_)) {
                    return true;
                }
                match inner.reload_committed().await {
                    Ok(()) => {
                        tracing::info!(
                            "{}",
                            super::handed_over_message(dataset, holder.as_deref())
                        );
                    }
                    Err(error) => {
                        inner.stop = Some(Stop::Fenced);
                        tracing::warn!(
                            "{} {error}",
                            super::handed_over_message(dataset, holder.as_deref())
                        );
                    }
                }
            }
        }
        true
    }

    /// Hand the writer lease back if this instance holds it.
    pub(super) async fn release_lease(&self) {
        let Some(lease) = &self.lease else {
            return;
        };
        let inner = self.inner.take().await;
        if matches!(inner.head, Head::Writer(_)) {
            inner.data_writes.set(false);
            lease.release().await;
        }
    }

    /// Stop taking this log's writer lease, and hand it back if this instance
    /// holds it, reading the log as a replica from then on: this instance's
    /// Spicepod defines the dataset differently from its copy, so it must not
    /// write the copy, and the instance whose definition matches takes the
    /// lease over without waiting for it to lapse.
    pub(super) async fn decline_lease(&self) {
        let Some(lease) = &self.lease else {
            return;
        };
        lease
            .declined
            .store(true, std::sync::atomic::Ordering::Release);
        let mut inner = self.inner.take().await;
        if !matches!(inner.head, Head::Writer(_)) {
            return;
        }
        inner.data_writes.set(false);
        lease.release().await;
        if let Err(error) = inner.reload_committed().await {
            // The gate stays closed and the next writer's head fences this one,
            // so a reload that fails leaves nothing to write here.
            tracing::debug!(
                "{} handed back its writer lease, and could not reload as a replica: {error}",
                subject(&lease.dataset)
            );
        }
    }

    /// Take back a writer lease this instance declined, now, before a drop: an
    /// explicit drop (`mode: file_create`) replaces the copy whatever it was
    /// built from. A lease another instance holds still leaves this one a
    /// replica, which refuses the drop.
    pub(super) async fn reclaim_declined_lease(&self) {
        let Some(lease) = &self.lease else {
            return;
        };
        if lease
            .declined
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            self.keep_lease().await;
        }
    }

    /// Take this log's writer lease again when it is free: this instance's
    /// Spicepod defines the dataset as its copy records it.
    pub(super) fn accept_lease(&self) {
        if let Some(lease) = &self.lease {
            lease
                .declined
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    /// How often [`Self::keep_lease`] runs, when the log has a lease.
    pub(super) fn lease_interval(&self) -> Option<std::time::Duration> {
        self.lease.as_ref().map(WriterLease::renew_every)
    }

    /// This log's part of a transaction across datasets: commit its buffered
    /// changes, then a `Prepare` holding the publications' actions. Returns the
    /// footprint. The caller holds [`StateSlot::reserve`].
    pub(super) async fn prepare(
        &self,
        txn: &str,
        publications: &[crate::catalog::CatalogPublication<'_>],
    ) -> CatalogResult<Vec<String>> {
        let mut inner = self.inner.take_reserved().await;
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
                actions: Record { actions: batch }.encode_to_vec(),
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

    /// Commit `actions` as a change made by a catalog method.
    pub(super) async fn commit_actions(&self, actions: Vec<Action>) -> CatalogResult<()> {
        if actions.is_empty() {
            return Ok(());
        }
        self.inner.take().await.commit(actions).await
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
    /// published it waits for the state ([`Self::take_serving`]).
    pub(super) async fn read(&self) -> CatalogResult<Arc<DatasetStateReader>> {
        if let Some(published) = self.inner.published() {
            return Ok(published);
        }
        // A returned lease of a log that serves reads holds the state it published.
        Ok(Arc::clone(&self.take_serving().await?.reader))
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
        let started = tokio::time::Instant::now();
        loop {
            // Registered before the state is taken, so a recovery that returns
            // the lease after this check still wakes the wait below.
            let serving = self.inner.serving.notified();
            tokio::pin!(serving);
            serving.as_mut().enable();
            // A log reading its state back may have lent its state to the
            // recovery, which holds it across storage requests that can hang:
            // the wait for the state is bounded too, and past it the read fails
            // as the stopped log does.
            let reading_back = self.inner.reading_back.lock().clone();
            let inner = match reading_back {
                None => self.inner.take().await,
                Some((message, wait)) => {
                    match tokio::time::timeout_at(started + wait, self.inner.take()).await {
                        Ok(inner) => inner,
                        Err(_) => return Err(CatalogError::InvalidOperationNoSource { message }),
                    }
                }
            };
            match inner.stop {
                None | Some(Stop::Replica) => return Ok(inner),
                Some(Stop::Unresolved | Stop::Fenced)
                    if started.elapsed() < inner.config.read_back_wait =>
                {
                    let deadline = started + inner.config.read_back_wait;
                    drop(inner);
                    // Past the deadline the next pass fails as the stopped log does.
                    let _past_deadline = tokio::time::timeout_at(deadline, serving).await;
                }
                Some(stop) => return Err(inner.stopped(stop)),
            }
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

    /// The state, after following the writer's commits on a replica. Waits for
    /// a stopped log as [`Self::take_serving`] does.
    async fn take_followed(&self) -> CatalogResult<StateLease<'_>> {
        let mut inner = self.take_serving().await?;
        inner.follow().await?;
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
    ) -> CatalogResult<Self> {
        HeadLog::create(Arc::clone(&store), prefix.clone(), config.log)
            .await
            .map_err(invalid)?;
        Self::open_with_config(store, prefix, config, immediate, anchor, dataset).await
    }
    /// Replay committed records, then fence the previous writer with the next
    /// lease. An `immediate` log commits every change when it is made, even
    /// inside a deferred scope. Data paths under `anchor` are recorded relative
    /// to it ([`state_reader::stored_path`]).
    /// # Errors
    /// Returns an error on invalid history, takeover conflict, or storage failure.
    pub(super) async fn open_with_config(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: &str,
    ) -> CatalogResult<Self> {
        // Under a writer lease, the lease decides whether this instance opens
        // the log as its writer or as a replica.
        let lease = match config.access {
            Access::Leased(settings) => Some(WriterLease::new(&store, &prefix, settings, dataset)),
            Access::Writer | Access::Replica => None,
        };
        let mut config = config;
        let mut valid_until = None;
        if let Some(lease) = &lease {
            config.access = match lease.acquire().await? {
                LeaseRole::Holder {
                    valid_until: until, ..
                } => {
                    valid_until = Some(until);
                    Access::Writer
                }
                LeaseRole::Standby { .. } => Access::Replica,
            };
        }
        let data_writes = match config.access {
            Access::Writer => crate::catalog::DataWriteGate::open(),
            Access::Replica | Access::Leased(_) => crate::catalog::DataWriteGate::closed(),
        };
        if let Some(until) = valid_until {
            data_writes.hold_until(until);
        }
        let (inner, opened) = Inner::open(
            store,
            prefix,
            config,
            immediate,
            anchor,
            Arc::from(dataset),
            None,
        )
        .await?;
        let mut inner = inner;
        inner.data_writes = data_writes.clone();
        Ok(Self {
            opened,
            folder: String::new(),
            data_writes,
            lease,
            reopens: tokio::sync::watch::Sender::new(0),
            inner: Arc::new(StateSlot {
                available: Notify::new(),
                reserved: std::sync::atomic::AtomicBool::new(false),
                inner: Mutex::new(Some(inner)),
                published: arc_swap::ArcSwapOption::empty(),
                replica: std::sync::atomic::AtomicBool::new(false),
                serving: Notify::new(),
                reading_back: Mutex::new(None),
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
        let record = Record { actions };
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
        let state = &mut Arc::make_mut(&mut self.reader).state;
        if restore {
            state.apply(record)
        } else {
            state.apply_in_place(record)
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
        mut options: CreateTableOptions,
        id: String,
        snapshot: String,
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
    /// Replay the log at `prefix` and take it over with the next lease. With
    /// `held`, the lease this process wrote under, a log that has a newer one
    /// belongs to another instance: it is not taken over, and the error is
    /// [`FENCED_ON_REOPEN`].
    async fn open(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        config: NativeCatalogConfig,
        immediate: bool,
        anchor: Option<Arc<str>>,
        dataset: Arc<str>,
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
        let generation = reader
            .state()
            .head
            .lease
            .checked_add(1)
            .ok_or_else(|| invalid("catalog lease exhausted"))?;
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
        Ok(Self::assemble(
            store,
            prefix,
            config,
            immediate,
            anchor,
            dataset,
            (Head::Writer(Box::new(writer)), generation, replayed),
        ))
    }
    /// Whether a background task has to bring this log back.
    pub(super) fn needs_recovery(&self) -> bool {
        !self.recovering && matches!(self.stop, Some(Stop::Unresolved | Stop::Fenced))
    }
    /// Bring this log back from [`Stop::Unresolved`] by reopening it, or reload
    /// the committed state of a fenced one.
    pub(super) async fn recover(&mut self) -> CatalogResult<()> {
        match self.stop {
            Some(Stop::Unresolved) => {
                // The generation this writer held, read before the head is:
                // reading it records the head's state, which may be another
                // writer's, and the reopen must not take that generation as
                // its own.
                let held = self.writer()?.state().head.lease;
                if self.resolve_unresolved_attempt(held).await? {
                    tracing::info!(
                        "{} read its state back after an unconfirmed change and accepts changes again.",
                        subject(&self.dataset)
                    );
                    return Ok(());
                }
                let reopened = Self::open(
                    Arc::clone(&self.reader.store),
                    self.reader.prefix.clone(),
                    self.config,
                    self.immediate,
                    self.reader.anchor.clone(),
                    Arc::clone(&self.dataset),
                    Some(held),
                )
                .await;
                match reopened {
                    Ok((mut reopened, _)) => {
                        reopened.data_writes = self.data_writes.clone();
                        // Changes buffered but never committed were never
                        // acknowledged; the reopened state is what committed.
                        *self = reopened;
                        self.resolve_decided_transactions().await?;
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
    /// recorded outcome is left to its coordinator.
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
                super::transactions::read_decision(&self.reader.store, &transactions, &txn).await?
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

    /// Take the log over as its writer, from a replica: the same open a
    /// writer does at startup, which raises the head's generation so the
    /// previous writer's next commit fails, then replays what committed.
    async fn become_writer(&mut self) -> CatalogResult<()> {
        let mut config = self.config;
        config.access = Access::Writer;
        let (writer, _) = Self::open(
            Arc::clone(&self.reader.store),
            self.reader.prefix.clone(),
            config,
            self.immediate,
            self.reader.anchor.clone(),
            Arc::clone(&self.dataset),
            None,
        )
        .await?;
        let mut writer = writer;
        writer.data_writes = self.data_writes.clone();
        writer.revision = self.revision + 1;
        *self = writer;
        self.resolve_decided_transactions().await?;
        Ok(())
    }
    /// The error a caller gets from a log stopped for `stop`.
    fn stopped(&self, stop: Stop) -> CatalogError {
        CatalogError::InvalidOperationNoSource {
            message: self.stop_message(stop),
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
                reread: false,
                data_writes: crate::catalog::DataWriteGate::closed(),
                stop,
                recovering: false,
                unresolved_attempt: None,
                dataset,
                config,
                floor_state,
                since_floor,
                staged_checkpoint: 0,
                pending: Vec::new(),
                immediate,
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
    /// read its head: one conditional GET when nothing changed. Returns the
    /// log's revision afterwards. The writer's own state is always current.
    pub(super) async fn follow(&mut self) -> CatalogResult<u64> {
        let Head::Replica(reader) = &mut self.head else {
            return Ok(self.revision);
        };
        let poll = if self.reread {
            Poll::Reopen
        } else {
            reader.poll().await.map_err(invalid)?
        };
        match poll {
            Poll::Unchanged => {}
            Poll::Records(entries) => {
                if entries.is_empty() {
                    return Ok(self.revision);
                }
                self.revision += 1;
                // Applied to a copy, so the state published for reads holds
                // either none of the batch or all of it.
                let mut state = self.reader.state.clone();
                if let Err(error) = Self::apply_followed(&mut state, entries) {
                    self.reread = true;
                    return Err(error);
                }
                Arc::make_mut(&mut self.reader).state = state;
            }
            Poll::Reopen => {
                // The writer checkpointed past this replica's cursor and the
                // records in between may be collected, or a batch failed to
                // apply after changing part of the state: read the log again.
                self.reread_as_replica().await?;
                self.reread = false;
            }
        }
        Ok(self.revision)
    }

    /// Read the committed log again from its head and follow it from there as
    /// a replica.
    async fn reread_as_replica(&mut self) -> CatalogResult<()> {
        let (reader, opened) =
            Reader::open(Arc::clone(&self.reader.store), self.reader.prefix.clone())
                .await
                .map_err(invalid)?;
        let replayed = replay_state(opened)?;
        self.replace_state(replayed.state);
        self.revision += 1;
        self.floor_state = replayed.floor_state;
        self.since_floor = replayed.since_floor;
        self.head = Head::Replica(Box::new(reader));
        Ok(())
    }

    /// Apply records followed from the writer, in order.
    fn apply_followed(
        state: &mut DatasetState,
        entries: Vec<object_store_occ::headlog::RecordWithCommit>,
    ) -> CatalogResult<()> {
        for entry in entries {
            for payload in Group::decode(entry.record.payload)
                .map_err(invalid)?
                .payloads
            {
                let record = Record::decode(payload).map_err(invalid)?;
                state.apply(&record).map_err(invalid)?;
            }
        }
        Ok(())
    }
}

fn replica_error(dataset: &str) -> CatalogError {
    CatalogError::InvalidOperationNoSource {
        message: replica_change_message(dataset),
    }
}

#[cfg(test)]
mod tests {
    use super::super::LeaseSettings;
    use super::{Access, Arc, DatasetStateReader, Domain, NativeCatalogConfig};
    use object_store::{ObjectStore, memory::InMemory, path::Path};
    use parking_lot::Mutex;

    const KEY: &str = "cdc-checkpoint";
    const REPLICA_VALUE: &[u8] = b"replica-state";
    const LATEST_VALUE: &[u8] = b"log-latest";

    fn leased_config(identity: &'static str) -> NativeCatalogConfig {
        NativeCatalogConfig {
            access: Access::Leased(LeaseSettings {
                duration: std::time::Duration::from_secs(60),
                identity: Some(identity),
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

    async fn replica_ready_to_take_over() -> Domain {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = Path::from("catalog");
        let writer = Domain::create_with_config(
            Arc::clone(&store),
            prefix.clone(),
            leased_config("writer"),
            true,
            None,
            "orders",
        )
        .await
        .expect("create writer");
        writer
            .set_sidecar_value(KEY, Some(REPLICA_VALUE.to_vec()))
            .await
            .expect("record the state the replica opens");

        let replica = Domain::open_with_config(
            store,
            prefix,
            leased_config("replica"),
            true,
            None,
            "orders",
        )
        .await
        .expect("open replica");
        assert_eq!(
            value(&replica.read().await.expect("publish replica state")),
            Some(REPLICA_VALUE.to_vec())
        );

        writer
            .set_sidecar_value(KEY, Some(LATEST_VALUE.to_vec()))
            .await
            .expect("advance the writer state");
        writer.release_lease().await;
        replica
    }

    #[tokio::test]
    async fn writer_publication_never_exposes_replica_state_as_writer_state() {
        let replica = replica_ready_to_take_over().await;
        let observed = Arc::new(Mutex::new(None));
        let observed_in_hook = Arc::clone(&observed);
        *replica.inner.between_role_and_state.lock() = Some(Box::new(move |slot| {
            *observed_in_hook.lock() = Some(slot.published_by_writer().as_deref().and_then(value));
        }));

        assert!(replica.keep_lease().await);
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
        let replica = replica_ready_to_take_over().await;
        let observed = Arc::new(Mutex::new(None));
        let observed_in_hook = Arc::clone(&observed);
        let gate = replica.data_writes.clone();
        *replica.inner.after_writer_gate_open.lock() = Some(Box::new(move |slot| {
            *observed_in_hook.lock() =
                Some((gate.allows(), slot.published().as_deref().and_then(value)));
        }));

        assert!(replica.keep_lease().await);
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
