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

//! Which of a table's provider instances may write while a reload opens a
//! replacement over the replaced instance's pins
//! ([`super::table::CayenneTableProviderBuilder::with_snapshot_dir_pins`]).
//!
//! The replacement loads the table's state from the catalog it shares with
//! the replaced instance: the current snapshot and its files, the tombstones,
//! the insert records, the inline rows and the sequence numbers. A change the
//! replaced instance committed after that load would be in the catalog but
//! not in the replacement, whose maintenance could then clear it (a rewrite
//! or a datalake move clears the tombstones its output covers, by the
//! sequence numbers it allocated from the catalog itself) or whose recovery
//! could destroy the staged files of a write the replaced instance was still
//! running. So the two never write at once.
//!
//! Each instance admits a write ([`WriteAdmission::admit`]) before it changes
//! anything and holds the [`WritePermit`] until the write has committed or
//! failed: a publication that runs on in a task of its own, so that a
//! cancelled caller cannot stop it halfway, holds a permit of its own until
//! it ends, and the commit of changes a deferred scope buffered runs under
//! the permit of the write that buffered them. A staged batch is admitted
//! when it is sent for its commit, before it is checked or queued, and the
//! round that commits it holds its permit until the batch is answered
//! ([`super::table::CayenneTableProvider::commit_staged_files`]): its
//! commit reaches the shared catalog itself, past this instance's
//! [`FencedCatalog`], so the permit is what makes a replacement wait for it
//! or refuse it. Before it reads any of the
//! table's state, a replacement closes the admission of every instance opened
//! over the same pins before it and waits until each has no admitted write
//! left ([`HandOver::take_over`]), then waits for the catalog to finish any
//! change of theirs whose caller went away while it was bound to land
//! ([`MetadataCatalog::settle_changes`]: a `SQLite` transaction's `COMMIT`
//! already on the writer thread). Every change those instances commit is then
//! in the state the replacement loads, and none lands after it: a write they
//! are asked for later is refused before it changes anything, with
//! [`Error::WriteConflict`], and its retry reaches the replacement. The wait
//! has no bound, so a replacement opens only once a long write to the replaced
//! instance ends; the runtime stops a dataset's writes before it reloads it.
//! A caller that holds a write of the replaced instance (a staged append's
//! receipt) must settle it before it waits for a replacement to open.
//!
//! Opens over the same pins take turns ([`Opening`]): one waits until the
//! open before it has returned, failed or been cancelled. A take-over
//! cancelled while it waits admits writes on the instances it closed again,
//! since the replacement has read nothing; once the wait has ended, they stay
//! closed even if the open then fails, since what that open did may have
//! changed the state they loaded.
//!
//! Once its writes have ended, a replaced instance's maintenance is closed
//! too, so it starts no more. Maintenance it is already running is its
//! caller's to wait for ([`super::table::CayenneTableProvider::quiesce`]), as
//! the runtime does before a reload. Its catalog ([`FencedCatalog`]) refuses
//! every change once its admission is closed and nothing it admitted is still
//! running, with [`CatalogError::TableReloaded`], so a change outside any
//! admitted write, such as a pass of maintenance nobody quiesced, cannot land
//! after the replacement loaded the table's state either. A commit of changes
//! a deferred scope buffered is not refused: the shared catalog applied them
//! to the state the replacement loaded when it buffered them.
//!
//! A query or another dataset can still hold a replaced instance. In an
//! object-native location it then follows the dataset head as a replica does
//! ([`WriteAdmission::is_replaced`]), so it serves what the replacement commits.
//! Until the replacement has opened or changes the dataset, the replaced
//! instance answers from the state it loaded, which is still the committed one:
//! if the open fails because the store does, its queries need not.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use parking_lot::Mutex as ParkingMutex;

use super::{Error, Result};
use crate::catalog::{
    CatalogError, CatalogPublication, CatalogResult, ColdTombstoneKeep, DataWriteGate,
    DatalakeMoveRead, FollowedCommits, MemTierDurableCommit, MetadataCatalog,
    SnapshotSequenceCommit,
};
use crate::metadata::{
    ColdTierFile, CreateTableOptions, DeleteFile, IndexRunRecord, InlinedData, InlinedDataStats,
    InlinedDelete, PartitionMetadata, SnapshotFile, SnapshotFileStatistics, TableMetadata,
    TableStatistics, TableStorageStats,
};

/// Whether one provider instance may still write its table, and the writes it
/// has admitted that are still running.
#[derive(Debug)]
pub(crate) struct WriteAdmission {
    /// Held only to change or read the counts, never across an await.
    state: ParkingMutex<AdmissionState>,
    /// Woken when the last write or catalog change of a closed admission ends.
    idle: tokio::sync::Notify,
    /// The instance's maintenance flag and its wake-up, which the take-over
    /// sets as [`super::table::CayenneTableProvider::quiesce`] does, so the
    /// replaced instance starts no more maintenance.
    maintenance_closed: Arc<AtomicBool>,
    maintenance_close: Arc<tokio::sync::watch::Sender<bool>>,
    /// Set once a take-over has waited for this instance's writes to end and its
    /// replacement has opened or is about to change the table, and never cleared:
    /// only a replacement changes the table from then on.
    replaced: tokio::sync::watch::Sender<bool>,
    /// The instances this one takes over from, until they are marked
    /// [`Self::replaced`].
    predecessors: ParkingMutex<Vec<Weak<WriteAdmission>>>,
    /// Test-only: told when [`Self::drained`] waits for a write still running
    /// ([`HandOver::on_wait_for_writes`]).
    #[cfg(test)]
    on_wait: ParkingMutex<Option<tokio::sync::oneshot::Sender<()>>>,
    /// Test-only: the snapshot whose manifest [`FencedCatalog`] fails to read.
    #[cfg(test)]
    pub(crate) test_unreadable_snapshot: ParkingMutex<Option<String>>,
}

#[derive(Debug, Default)]
struct AdmissionState {
    /// Set by a replacement's [`HandOver::take_over`], and cleared again only
    /// when that take-over is cancelled before the writes it waits for end.
    closed: bool,
    /// Writes admitted and not yet ended.
    writes: usize,
    /// Catalog changes [`FencedCatalog`] let through that have not returned.
    changes: usize,
    /// Moves when a write that is not nested in another begins or ends.
    turnover: u64,
}

impl AdmissionState {
    fn drained(&self) -> bool {
        self.writes == 0 && self.changes == 0
    }
}

impl WriteAdmission {
    pub(crate) fn new(
        maintenance_closed: Arc<AtomicBool>,
        maintenance_close: Arc<tokio::sync::watch::Sender<bool>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: ParkingMutex::new(AdmissionState::default()),
            idle: tokio::sync::Notify::new(),
            maintenance_closed,
            maintenance_close,
            replaced: tokio::sync::watch::channel(false).0,
            predecessors: ParkingMutex::default(),
            #[cfg(test)]
            on_wait: ParkingMutex::new(None),
            #[cfg(test)]
            test_unreadable_snapshot: ParkingMutex::new(None),
        })
    }

    /// Admit a write to `table`, which runs until the returned permit drops.
    ///
    /// A write nested in one this admission admitted, run within it
    /// ([`within`]), is admitted even once a replacement closed it: the outer
    /// write still runs, so the take-over waits for both, and refusing the
    /// inner part would leave the outer one half done.
    ///
    /// # Errors
    ///
    /// [`Error::WriteConflict`], before anything changed, once a replacement
    /// took the table over: the retry reaches the replacement.
    pub(crate) fn admit(self: &Arc<Self>, table: &str) -> Result<WritePermit> {
        let nested = ADMITTED
            .try_with(|held| held.iter().any(|admission| Arc::ptr_eq(admission, self)))
            .unwrap_or(false);
        let mut state = self.state.lock();
        if state.closed && !nested {
            return Err(Error::WriteConflict {
                table: table.to_string(),
            });
        }
        state.writes += 1;
        state.turnover += u64::from(!nested);
        drop(state);
        self.mark_replaced();
        Ok(WritePermit {
            admission: Arc::clone(self),
            nested,
        })
    }

    /// Let a catalog change through, which runs until the returned guard
    /// drops: always while the admission is open, and once it is closed only
    /// while a write it admitted still runs, which the take-over waits for.
    /// Once a closed admission has no write left, it lets no change through.
    fn enter_change(self: &Arc<Self>) -> Option<ChangeGuard> {
        let change = self.enter_change_that_keeps_rows()?;
        self.mark_replaced();
        Some(change)
    }

    /// [`Self::enter_change`], for a change that leaves the rows of the table as
    /// they are, so an instance this one takes over from may still serve them.
    fn enter_change_that_keeps_rows(self: &Arc<Self>) -> Option<ChangeGuard> {
        let mut state = self.state.lock();
        if state.closed && state.writes == 0 {
            return None;
        }
        state.changes += 1;
        Some(ChangeGuard {
            admission: Arc::clone(self),
        })
    }

    fn end_write(&self, nested: bool) {
        let mut state = self.state.lock();
        state.writes -= 1;
        state.turnover += u64::from(!nested);
        if state.closed && state.drained() {
            self.idle.notify_waiters();
        }
    }

    fn end_change(&self) {
        let mut state = self.state.lock();
        state.changes -= 1;
        if state.closed && state.drained() {
            self.idle.notify_waiters();
        }
    }

    /// The writes admitted that have not ended.
    pub(crate) fn writes_running(&self) -> usize {
        self.state.lock().writes
    }

    /// Unchanged for as long as no write, other than one nested in a running
    /// one, begins or ends.
    pub(crate) fn turnover(&self) -> u64 {
        self.state.lock().turnover
    }

    /// Whether a replacement has taken the table over from this instance.
    pub(crate) fn is_closed(&self) -> bool {
        self.state.lock().closed
    }

    /// Whether every write of this instance has ended, so that it never writes
    /// the table again, and its replacement has opened or may have changed it.
    pub(crate) fn is_replaced(&self) -> bool {
        *self.replaced.borrow()
    }

    /// Mark the instances this one takes over from as replaced. Called before
    /// this instance changes anything, and once it has opened.
    pub(crate) fn mark_replaced(&self) {
        // Held until each is marked, so a change beside this one waits for that.
        let mut predecessors = self.predecessors.lock();
        for admission in predecessors.drain(..) {
            if let Some(admission) = admission.upgrade() {
                admission.replaced.send_replace(true);
            }
        }
    }

    /// How many wait in [`Self::watch_replaced`].
    #[cfg(test)]
    pub(crate) fn replaced_watchers(&self) -> usize {
        self.replaced.receiver_count()
    }

    /// Told when [`Self::is_replaced`] becomes true.
    pub(crate) fn watch_replaced(&self) -> tokio::sync::watch::Receiver<bool> {
        self.replaced.subscribe()
    }

    /// Refuse every write from now on. Returns whether this call closed it,
    /// that is, whether it admitted writes until now.
    fn close_writes(&self) -> bool {
        !std::mem::replace(&mut self.state.lock().closed, true)
    }

    /// Admit writes again: the take-over that closed the admission was
    /// cancelled before the replacement read anything.
    fn reopen_writes(&self) {
        self.state.lock().closed = false;
    }

    /// Stop the instance's maintenance from starting, as
    /// [`super::table::CayenneTableProvider::quiesce`] does.
    fn close_maintenance(&self) {
        self.maintenance_closed.store(true, Ordering::SeqCst);
        self.maintenance_close.send_replace(true);
    }

    /// Wait until nothing this closed admission let through is still running.
    async fn drained(&self) {
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            // Registered before the counts are read, so a write that ends
            // between the read and the wait still wakes it.
            idle.as_mut().enable();
            if self.state.lock().drained() {
                return;
            }
            #[cfg(test)]
            if let Some(report) = self.on_wait.lock().take() {
                let _ = report.send(());
            }
            idle.await;
        }
    }
}

/// One admitted write of a table, running until this drops
/// ([`super::table::CayenneTableProvider::admit_write`]).
#[derive(Debug)]
#[must_use = "a write is admitted only while its permit is held"]
pub struct WritePermit {
    admission: Arc<WriteAdmission>,
    /// Whether it was admitted within another write of the same admission.
    nested: bool,
}

tokio::task_local! {
    /// The admissions whose writes the running task is part of ([`within`]).
    static ADMITTED: Vec<Arc<WriteAdmission>>;
}

impl WritePermit {
    /// Run `write`, the body of the write this permit admitted, so that a
    /// write it starts on the same table in this task is part of it
    /// ([`WriteAdmission::admit`]). A task `write` spawns is not part of it:
    /// take a permit within `write` and move it into the task, which is then
    /// admitted as part of this write.
    ///
    /// `write` is boxed when this is called: writes nest (a CDC batch's
    /// groups, a MERGE's legs, the appends of a write), and a caller that held
    /// each nested write inline would copy it through its own stack frame when
    /// it starts it, so a deep write could overflow the thread's stack. The
    /// admissions it runs within are read when the returned future is first
    /// polled, in the task that polls it.
    pub fn within<F: std::future::Future>(
        &self,
        write: F,
    ) -> impl std::future::Future<Output = F::Output> {
        let admission = Arc::clone(&self.admission);
        let write = Box::pin(write);
        async move {
            let mut held = ADMITTED.try_with(Clone::clone).unwrap_or_default();
            held.push(admission);
            ADMITTED.scope(held, write).await
        }
    }
}

impl Drop for WritePermit {
    fn drop(&mut self) {
        self.admission.end_write(self.nested);
    }
}

/// One catalog change [`FencedCatalog`] let through, running until this drops.
struct ChangeGuard {
    admission: Arc<WriteAdmission>,
}

impl Drop for ChangeGuard {
    fn drop(&mut self) {
        self.admission.end_change();
    }
}

/// The admissions of the provider instances opened over one set of pins, the
/// newest last. Shared through [`super::table::SnapshotDirPins`].
#[derive(Debug, Default)]
pub(crate) struct HandOver {
    /// The newest admission, and while a take-over waits, the ones it closed.
    admissions: ParkingMutex<Vec<Arc<WriteAdmission>>>,
    /// Held by an open from the start of its take-over until it returns
    /// ([`Opening`]), so opens over these pins take turns.
    opening: Arc<tokio::sync::Mutex<()>>,
    /// Test-only reports from the take-overs over these pins
    /// ([`HandOver::on_wait_for_writes`], [`HandOver::on_settle`]).
    #[cfg(test)]
    probe: ParkingMutex<TakeOverProbe>,
}

/// Where a take-over over one set of pins waits, reported once each to a test
/// that asked, so the test sees the open stop there rather than how long the
/// open took.
#[cfg(test)]
#[derive(Debug, Default)]
struct TakeOverProbe {
    waits_for_writes: Option<tokio::sync::oneshot::Sender<()>>,
    settles: Option<tokio::sync::oneshot::Sender<()>>,
}

#[cfg(test)]
impl HandOver {
    /// Reports when the next take-over over these pins waits for a write of
    /// the first instance it replaces that is still running.
    pub(crate) fn on_wait_for_writes(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (report, reported) = tokio::sync::oneshot::channel();
        self.probe.lock().waits_for_writes = Some(report);
        reported
    }

    /// Reports when the next take-over over these pins that replaced an
    /// instance waits for its catalog to settle.
    pub(crate) fn on_settle(&self) -> tokio::sync::oneshot::Receiver<()> {
        let (report, reported) = tokio::sync::oneshot::channel();
        self.probe.lock().settles = Some(report);
        reported
    }

    /// Reports to [`Self::on_settle`]: the open is about to wait for its
    /// catalog to settle.
    pub(crate) fn report_settle(&self) {
        if let Some(report) = self.probe.lock().settles.take() {
            let _ = report.send(());
        }
    }
}

/// An open's turn over its pins, from the start of its take-over until it
/// returns, fails or is cancelled: the next open's take-over waits for it.
#[derive(Debug)]
#[must_use = "the next open over the same pins waits only while this is held"]
pub(crate) struct Opening {
    _turn: tokio::sync::OwnedMutexGuard<()>,
    /// The admission of the instance that opens.
    next: Arc<WriteAdmission>,
    /// Whether the take-over stopped any instance opened over the pins
    /// before this one.
    replaced: bool,
}

impl Opening {
    /// Whether the take-over stopped any instance opened over the pins before
    /// this one, whose changes the open lets settle before it reads the table.
    pub(crate) fn replaced_any(&self) -> bool {
        self.replaced
    }

    /// The open succeeded: the instances it took over from follow it from now on.
    pub(crate) fn completed(self) {
        self.next.mark_replaced();
    }
}

impl HandOver {
    /// Make `next` the admission of the instance that writes the table, and
    /// wait until every instance opened over these pins before it has stopped
    /// writing: each is closed, and each write it admitted has ended. Their
    /// maintenance is then closed. Hold the returned turn until the open that
    /// took over returns.
    ///
    /// Cancelled while it waits, the take-over admits writes on the instances
    /// it closed again and leaves `next` out.
    pub(crate) async fn take_over(&self, next: &Arc<WriteAdmission>) -> Opening {
        let turn = Arc::clone(&self.opening).lock_owned().await;
        let (replaced, closed_here) = {
            let mut admissions = self.admissions.lock();
            let replaced = admissions.clone();
            let closed_here: Vec<Arc<WriteAdmission>> = replaced
                .iter()
                .filter(|admission| admission.close_writes())
                .cloned()
                .collect();
            admissions.push(Arc::clone(next));
            (replaced, closed_here)
        };
        let mut reopen = ReopenIfCancelled {
            hand_over: self,
            next,
            closed_here: Some(closed_here),
        };
        for admission in &replaced {
            #[cfg(test)]
            if let Some(report) = self.probe.lock().waits_for_writes.take() {
                *admission.on_wait.lock() = Some(report);
            }
            admission.drained().await;
        }
        reopen.closed_here = None;
        // Drained once is drained for good: closed, nothing new is let through.
        for admission in &replaced {
            admission.close_maintenance();
        }
        {
            // One whose open failed leaves those it took over from to `next`.
            let mut predecessors = next.predecessors.lock();
            for admission in &replaced {
                predecessors.append(&mut admission.predecessors.lock());
                predecessors.push(Arc::downgrade(admission));
            }
            predecessors.retain(|admission| admission.strong_count() > 0);
        }
        self.admissions
            .lock()
            .retain(|admission| !replaced.iter().any(|done| Arc::ptr_eq(done, admission)));
        Opening {
            _turn: turn,
            next: Arc::clone(next),
            replaced: !replaced.is_empty(),
        }
    }
}

/// Undoes a take-over dropped while it waits: the replacement read nothing,
/// so the instances it closed write the table again. Dropped before the
/// take-over's turn, so the next open finds them open.
struct ReopenIfCancelled<'a> {
    hand_over: &'a HandOver,
    next: &'a Arc<WriteAdmission>,
    /// `None` once the wait has ended.
    closed_here: Option<Vec<Arc<WriteAdmission>>>,
}

impl Drop for ReopenIfCancelled<'_> {
    fn drop(&mut self) {
        let Some(closed_here) = self.closed_here.take() else {
            return;
        };
        self.hand_over
            .admissions
            .lock()
            .retain(|admission| !Arc::ptr_eq(admission, self.next));
        for admission in &closed_here {
            admission.reopen_writes();
        }
    }
}

/// Whether `a` and `b` reach the same catalog, through a [`FencedCatalog`] or
/// not: each provider's is a catalog of its own around the one they share.
pub(crate) fn same_catalog(a: &dyn MetadataCatalog, b: &dyn MetadataCatalog) -> bool {
    std::ptr::addr_eq(a.as_any(), b.as_any())
}

/// A provider instance's catalog: every read goes through, and every change
/// goes through only while the instance's admission lets it
/// ([`WriteAdmission::enter_change`]). Each method is forwarded explicitly,
/// defaulted ones included, so the wrapped catalog's own implementation runs.
pub(crate) struct FencedCatalog {
    inner: Arc<dyn MetadataCatalog>,
    admission: Arc<WriteAdmission>,
    table_name: Arc<str>,
}

impl FencedCatalog {
    pub(crate) fn new(
        inner: Arc<dyn MetadataCatalog>,
        admission: Arc<WriteAdmission>,
        table_name: &str,
    ) -> Self {
        // Around the shared catalog itself, so the replaced instance's fence,
        // closed by this instance's take-over, never refuses this one's changes.
        let inner = inner.unfenced().unwrap_or(inner);
        Self {
            inner,
            admission,
            table_name: Arc::from(table_name),
        }
    }

    fn admit_change(&self) -> CatalogResult<ChangeGuard> {
        self.admission
            .enter_change()
            .ok_or_else(|| CatalogError::TableReloaded {
                table_name: self.table_name.to_string(),
            })
    }
}

#[async_trait]
#[deny(clippy::missing_trait_methods)]
impl MetadataCatalog for FencedCatalog {
    fn as_any(&self) -> &dyn std::any::Any {
        self.inner.as_any()
    }

    fn unfenced(&self) -> Option<Arc<dyn MetadataCatalog>> {
        Some(Arc::clone(&self.inner))
    }

    async fn commit_publications(
        &self,
        publications: &[CatalogPublication<'_>],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.commit_publications(publications).await
    }

    // A flush commits changes a deferred scope buffered, which the shared
    // catalog applied to the state a replacement loads when it buffered them.
    // Refused, they would stay applied and uncommitted, for the next commit to
    // carry, while the scope that buffered them takes the refusal as a failure
    // and removes their files. So a flush is not fenced; a write runs its
    // flush under its permit, which the take-over waits for.
    async fn commit_pending(&self) -> CatalogResult<()> {
        self.inner.commit_pending().await
    }

    async fn commit_pending_for(&self, table_id: &str) -> CatalogResult<()> {
        self.inner.commit_pending_for(table_id).await
    }

    async fn commit_pending_for_joining(
        &self,
        table_id: &str,
        join_for: std::time::Duration,
    ) -> CatalogResult<()> {
        self.inner
            .commit_pending_for_joining(table_id, join_for)
            .await
    }

    async fn settle_changes(&self) -> CatalogResult<()> {
        self.inner.settle_changes().await
    }

    async fn table_change_revision(&self, table_id: &str) -> Option<u64> {
        self.inner.table_change_revision(table_id).await
    }

    // A held change has not been applied anywhere, so unlike a flush it is
    // fenced: refused after a take-over, nothing of it reaches the log.
    async fn commit_held(
        &self,
        table_id: &str,
        base: u64,
        actions: Vec<cayenne_metastore_actions::Action>,
    ) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner.commit_held(table_id, base, actions).await
    }

    fn commits_source_positions(&self) -> bool {
        self.inner.commits_source_positions()
    }

    async fn list_pending_write_back(
        &self,
        table_id: &str,
        limit: usize,
        after: Option<&(i64, Vec<u8>)>,
    ) -> CatalogResult<Vec<(Vec<u8>, i64)>> {
        self.inner
            .list_pending_write_back(table_id, limit, after)
            .await
    }

    async fn clear_pending_write_back(
        &self,
        table_id: &str,
        keys: &[(Vec<u8>, i64)],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_pending_write_back(table_id, keys).await
    }

    async fn pending_write_back_count(&self, table_id: &str) -> CatalogResult<i64> {
        self.inner.pending_write_back_count(table_id).await
    }

    async fn init(&self) -> CatalogResult<()> {
        self.inner.init().await
    }

    async fn follow_commits(
        &self,
        table_id: &str,
        served_revision: u64,
    ) -> CatalogResult<FollowedCommits> {
        self.inner.follow_commits(table_id, served_revision).await
    }

    fn data_write_gate(&self, table_id: &str) -> DataWriteGate {
        self.inner.data_write_gate(table_id)
    }

    async fn list_table_names(&self) -> CatalogResult<Vec<String>> {
        self.inner.list_table_names().await
    }

    // For a table the catalog holds, which a reload creates again, this stores at
    // most its settings, a wider schema and its definition. The caller marks the
    // instances it takes over from when the catalog holds none
    // ([`WriteAdmission::mark_replaced`]).
    async fn create_table(&self, options: CreateTableOptions) -> CatalogResult<String> {
        let _change = self
            .admission
            .enter_change_that_keeps_rows()
            .ok_or_else(|| CatalogError::TableReloaded {
                table_name: self.table_name.to_string(),
            })?;
        self.inner.create_table(options).await
    }

    async fn get_table(&self, table_name: &str) -> CatalogResult<TableMetadata> {
        self.inner.get_table(table_name).await
    }

    async fn update_table_schema(&self, table_id: &str, schema: &SchemaRef) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.update_table_schema(table_id, schema).await
    }

    async fn update_table_schema_dropping_statistics(
        &self,
        table_id: &str,
        schema: &SchemaRef,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .update_table_schema_dropping_statistics(table_id, schema)
            .await
    }

    async fn set_current_snapshot(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .set_current_snapshot(
                table_id,
                replaced_snapshot_id,
                new_snapshot_id,
                read_files,
                manifest,
            )
            .await
    }

    async fn increment_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        let _change = self.admit_change()?;
        self.inner.increment_sequence_number(table_id).await
    }

    async fn get_sequence_number(&self, table_id: &str) -> CatalogResult<i64> {
        self.inner.get_sequence_number(table_id).await
    }

    async fn reserve_sequence_numbers(&self, table_id: &str, count: u32) -> CatalogResult<i64> {
        let _change = self.admit_change()?;
        self.inner.reserve_sequence_numbers(table_id, count).await
    }

    async fn add_delete_file(&self, delete_file: DeleteFile) -> CatalogResult<String> {
        let _change = self.admit_change()?;
        self.inner.add_delete_file(delete_file).await
    }

    async fn add_delete_files(&self, delete_files: Vec<DeleteFile>) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.add_delete_files(delete_files).await
    }

    async fn commit_delete_files_with_inlined_rewrite(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        replaced_delete_file_ids: Vec<String>,
        removed_files: crate::catalog::RemovedDataFiles,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_delete_files_with_inlined_rewrite(
                delete_files,
                table_id,
                updated_data,
                deleted_inlined_ids,
                replaced_delete_file_ids,
                removed_files,
            )
            .await
    }

    async fn commit_mem_tier_durable(&self, commit: MemTierDurableCommit) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.commit_mem_tier_durable(commit).await
    }

    async fn get_table_delete_files(&self, table_id: &str) -> CatalogResult<Vec<DeleteFile>> {
        self.inner.get_table_delete_files(table_id).await
    }

    async fn get_orphan_eligible_delete_files(
        &self,
        table_id: &str,
        max_sequence: i64,
        limit: usize,
    ) -> CatalogResult<Vec<DeleteFile>> {
        self.inner
            .get_orphan_eligible_delete_files(table_id, max_sequence, limit)
            .await
    }

    async fn remove_delete_files(
        &self,
        table_id: &str,
        delete_file_ids: &[String],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .remove_delete_files(table_id, delete_file_ids)
            .await
    }

    async fn replace_key_delete_files(
        &self,
        table_id: &str,
        replaced_ids: &[String],
        replacement: DeleteFile,
    ) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner
            .replace_key_delete_files(table_id, replaced_ids, replacement)
            .await
    }

    async fn clear_delete_files(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_delete_files(table_id).await
    }

    async fn add_insert_record(
        &self,
        table_id: &str,
        pk_bytes: Vec<u8>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .add_insert_record(table_id, pk_bytes, sequence_number)
            .await
    }

    async fn add_insert_records_batch(
        &self,
        table_id: &str,
        pk_bytes_list: Vec<Vec<u8>>,
        sequence_number: i64,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .add_insert_records_batch(table_id, pk_bytes_list, sequence_number)
            .await
    }

    async fn commit_on_conflict_deletions(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_on_conflict_deletions(
                delete_files,
                table_id,
                insert_pk_bytes_list,
                insert_sequence,
                snapshot_sequence,
            )
            .await
    }

    async fn commit_on_conflict_deletions_with_tombstone(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
        inline_tombstone: Option<InlinedDelete>,
        pending_durable_flips: &[String],
    ) -> CatalogResult<Option<String>> {
        let _change = self.admit_change()?;
        self.inner
            .commit_on_conflict_deletions_with_tombstone(
                delete_files,
                table_id,
                insert_pk_bytes_list,
                insert_sequence,
                snapshot_sequence,
                inline_tombstone,
                pending_durable_flips,
            )
            .await
    }

    async fn get_insert_records(&self, table_id: &str) -> CatalogResult<HashMap<Box<[u8]>, i64>> {
        self.inner.get_insert_records(table_id).await
    }

    async fn clear_insert_records(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_insert_records(table_id).await
    }

    async fn set_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
        sequence_number: i64,
        files: Option<&[SnapshotFile]>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .set_snapshot_sequence(table_id, snapshot_id, sequence_number, files)
            .await
    }

    async fn get_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Option<i64>> {
        self.inner
            .get_snapshot_sequence(table_id, snapshot_id)
            .await
    }

    async fn get_all_snapshot_sequences(
        &self,
        table_id: &str,
    ) -> CatalogResult<HashMap<String, i64>> {
        self.inner.get_all_snapshot_sequences(table_id).await
    }

    async fn clear_snapshot_sequence(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .clear_snapshot_sequence(table_id, snapshot_id)
            .await
    }

    async fn commit_compaction(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_compaction(table_id, replaced_snapshot_id, new_snapshot_id)
            .await
    }

    async fn commit_replace_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        inputs: &[String],
        applied_deletes: &[String],
        outputs: crate::catalog::SnapshotManifest<'_>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_replace_files(table_id, snapshot_id, inputs, applied_deletes, outputs)
            .await
    }

    async fn commit_compaction_fenced(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        clear: crate::catalog::TombstoneClear<'_>,
        protected_snapshot_ids_to_clear: &[String],
        read_files: Option<&[String]>,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<crate::catalog::StatisticsCommit<'_>>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_compaction_fenced(
                table_id,
                replaced_snapshot_id,
                new_snapshot_id,
                clear,
                protected_snapshot_ids_to_clear,
                read_files,
                manifest,
                table_statistics,
            )
            .await
    }

    async fn swap_protected_snapshots(
        &self,
        table_id: &str,
        old_snapshot_ids: &[String],
        new_snapshot_id: &str,
        new_sequence_number: i64,
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
    ) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner
            .swap_protected_snapshots(
                table_id,
                old_snapshot_ids,
                new_snapshot_id,
                new_sequence_number,
                manifest,
            )
            .await
    }

    async fn commit_overwrite(
        &self,
        table_id: &str,
        new_snapshot_id: &str,
        inlined: Option<&InlinedData>,
        delete_files: &[crate::metadata::DeleteFile],
        manifest: Option<crate::catalog::SnapshotManifest<'_>>,
        table_statistics: Option<&TableStatistics>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_overwrite(
                table_id,
                new_snapshot_id,
                inlined,
                delete_files,
                manifest,
                table_statistics,
            )
            .await
    }

    async fn add_partition(&self, partition: PartitionMetadata) -> CatalogResult<String> {
        let _change = self.admit_change()?;
        self.inner.add_partition(partition).await
    }

    async fn get_partitions(&self, table_id: &str) -> CatalogResult<Vec<PartitionMetadata>> {
        self.inner.get_partitions(table_id).await
    }

    async fn stage_table_statistics(
        &self,
        stats: &TableStatistics,
    ) -> CatalogResult<crate::catalog::StagedTableStatistics> {
        let _change = self.admit_change()?;
        self.inner.stage_table_statistics(stats).await
    }

    async fn upsert_table_statistics(&self, stats: &TableStatistics) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.upsert_table_statistics(stats).await
    }

    async fn get_table_statistics(&self, table_id: &str) -> CatalogResult<Option<TableStatistics>> {
        self.inner.get_table_statistics(table_id).await
    }

    async fn unsketched_files(&self, table_id: &str) -> CatalogResult<Vec<String>> {
        self.inner.unsketched_files(table_id).await
    }

    async fn row_count_misses_rows(&self, table_id: &str) -> CatalogResult<bool> {
        self.inner.row_count_misses_rows(table_id).await
    }

    async fn clear_table_statistics(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_table_statistics(table_id).await
    }

    async fn upsert_snapshot_file_statistics(
        &self,
        stats: &SnapshotFileStatistics,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.upsert_snapshot_file_statistics(stats).await
    }

    async fn get_snapshot_file_statistics(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_path: &str,
    ) -> CatalogResult<Option<SnapshotFileStatistics>> {
        self.inner
            .get_snapshot_file_statistics(table_id, snapshot_id, file_path)
            .await
    }

    async fn clear_snapshot_file_statistics_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .clear_snapshot_file_statistics_except(table_id, snapshot_id)
            .await
    }

    async fn clear_snapshot_file_statistics(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_snapshot_file_statistics(table_id).await
    }

    async fn upsert_snapshot_file(&self, file: &SnapshotFile) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.upsert_snapshot_file(file).await
    }

    async fn upsert_snapshot_files(&self, files: &[SnapshotFile]) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.upsert_snapshot_files(files).await
    }

    async fn append_with_index_runs(
        &self,
        snapshot_id: &str,
        table_id: &str,
        manifest: crate::catalog::SnapshotManifest<'_>,
        requires_current: bool,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .append_with_index_runs(snapshot_id, table_id, manifest, requires_current)
            .await
    }

    async fn publish_protected_with_index_runs(
        &self,
        snapshot_id: &str,
        sequence: i64,
        table_id: &str,
        manifest: crate::catalog::SnapshotManifest<'_>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .publish_protected_with_index_runs(snapshot_id, sequence, table_id, manifest)
            .await
    }

    async fn upsert_current_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .upsert_current_snapshot_files(table_id, snapshot_id, files)
            .await
    }

    async fn replace_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        files: &[SnapshotFile],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .replace_snapshot_files(table_id, snapshot_id, files)
            .await
    }

    async fn get_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<Vec<SnapshotFile>> {
        #[cfg(test)]
        if self.admission.test_unreadable_snapshot.lock().as_deref() == Some(snapshot_id) {
            return Err(CatalogError::InvalidOperationNoSource {
                message: format!("injected: cannot read the manifest of snapshot {snapshot_id}"),
            });
        }
        self.inner.get_snapshot_files(table_id, snapshot_id).await
    }

    async fn get_all_snapshot_files(&self, table_id: &str) -> CatalogResult<Vec<SnapshotFile>> {
        self.inner.get_all_snapshot_files(table_id).await
    }

    async fn retired_files(&self, table_id: &str) -> CatalogResult<Option<Vec<String>>> {
        self.inner.retired_files(table_id).await
    }

    async fn committed_file_keys(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<std::collections::BTreeSet<String>>> {
        self.inner.committed_file_keys(table_id).await
    }

    fn keeps_retirement_record(&self) -> bool {
        self.inner.keeps_retirement_record()
    }

    fn saves_scan_file_statistics(&self) -> bool {
        self.inner.saves_scan_file_statistics()
    }

    fn committed_files_below(
        &self,
        table_id: &str,
        snapshot_id: &str,
        size: u64,
    ) -> Option<cayenne_metastore_actions::FilesBelow> {
        self.inner
            .committed_files_below(table_id, snapshot_id, size)
    }

    async fn forget_retired_files(&self, table_id: &str, keys: &[String]) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner.forget_retired_files(table_id, keys).await
    }

    async fn replaced_snapshots(
        &self,
        table_id: &str,
    ) -> CatalogResult<Option<Vec<(String, u64)>>> {
        self.inner.replaced_snapshots(table_id).await
    }

    async fn forget_replaced_snapshots(
        &self,
        table_id: &str,
        snapshots: &[(String, u64)],
    ) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner
            .forget_replaced_snapshots(table_id, snapshots)
            .await
    }

    async fn clear_snapshot_cached_metadata(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .clear_snapshot_cached_metadata(table_id, snapshot_id)
            .await
    }

    async fn clear_snapshot_files_except(
        &self,
        table_id: &str,
        snapshot_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .clear_snapshot_files_except(table_id, snapshot_id)
            .await
    }

    async fn clear_snapshot_files(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_snapshot_files(table_id).await
    }

    async fn remove_snapshot_files(
        &self,
        table_id: &str,
        snapshot_id: &str,
        file_names: &[String],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .remove_snapshot_files(table_id, snapshot_id, file_names)
            .await
    }

    async fn verify_existing_stored_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        self.inner
            .verify_existing_stored_data_files(table_name, verify_digests)
            .await
    }

    async fn verify_catalog_table_data_files(
        &self,
        table_name: &str,
        verify_digests: bool,
    ) -> CatalogResult<()> {
        self.inner
            .verify_catalog_table_data_files(table_name, verify_digests)
            .await
    }

    async fn list_cold_tier_files(&self, table_id: &str) -> CatalogResult<Vec<ColdTierFile>> {
        self.inner.list_cold_tier_files(table_id).await
    }

    async fn commit_overwrite_to_cold(
        &self,
        table_id: &str,
        replaced_snapshot_id: &str,
        new_snapshot_id: &str,
        cold_files: &[ColdTierFile],
        keep: ColdTombstoneKeep<'_>,
        read: Option<DatalakeMoveRead<'_>>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_overwrite_to_cold(
                table_id,
                replaced_snapshot_id,
                new_snapshot_id,
                cold_files,
                keep,
                read,
            )
            .await
    }

    async fn swap_cold_tier_files(
        &self,
        table_id: &str,
        removed_file_urls: &[String],
        added: &[ColdTierFile],
    ) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner
            .swap_cold_tier_files(table_id, removed_file_urls, added)
            .await
    }

    async fn clear_key_tombstones_at_or_below(
        &self,
        table_id: &str,
        cutoff: i64,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .clear_key_tombstones_at_or_below(table_id, cutoff)
            .await
    }

    async fn upsert_pk_index(
        &self,
        table_id: &str,
        snapshot_id: &str,
        index_blob: &[u8],
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .upsert_pk_index(table_id, snapshot_id, index_blob)
            .await
    }

    async fn get_pk_index(&self, table_id: &str) -> CatalogResult<Option<(String, Vec<u8>)>> {
        self.inner.get_pk_index(table_id).await
    }

    async fn clear_pk_index(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_pk_index(table_id).await
    }

    async fn register_index_run(&self, run: &IndexRunRecord) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.register_index_run(run).await
    }

    async fn list_index_runs(&self, table_id: &str) -> CatalogResult<Vec<IndexRunRecord>> {
        self.inner.list_index_runs(table_id).await
    }

    async fn remove_index_run(
        &self,
        table_id: &str,
        index_key: &str,
        run_name: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .remove_index_run(table_id, index_key, run_name)
            .await
    }

    async fn add_inlined_data(&self, data: InlinedData) -> CatalogResult<String> {
        let _change = self.admit_change()?;
        self.inner.add_inlined_data(data).await
    }

    async fn get_inlined_data(&self, table_id: &str) -> CatalogResult<Vec<InlinedData>> {
        self.inner.get_inlined_data(table_id).await
    }

    async fn get_inlined_data_above_sequence(
        &self,
        table_id: &str,
        after_sequence: i64,
    ) -> CatalogResult<Vec<InlinedData>> {
        self.inner
            .get_inlined_data_above_sequence(table_id, after_sequence)
            .await
    }

    async fn get_inlined_data_range(
        &self,
        table_id: &str,
        after_sequence: i64,
        through_sequence: i64,
        max_bytes: usize,
    ) -> CatalogResult<Vec<InlinedData>> {
        self.inner
            .get_inlined_data_range(table_id, after_sequence, through_sequence, max_bytes)
            .await
    }

    async fn get_inlined_data_for_partition(
        &self,
        table_id: &str,
        partition_key: &str,
    ) -> CatalogResult<Vec<InlinedData>> {
        self.inner
            .get_inlined_data_for_partition(table_id, partition_key)
            .await
    }

    async fn get_inlined_data_count(&self, table_id: &str) -> CatalogResult<i64> {
        self.inner.get_inlined_data_count(table_id).await
    }

    async fn get_inlined_data_stats(&self, table_id: &str) -> CatalogResult<InlinedDataStats> {
        self.inner.get_inlined_data_stats(table_id).await
    }

    async fn table_storage_stats(&self, table_id: &str) -> CatalogResult<TableStorageStats> {
        self.inner.table_storage_stats(table_id).await
    }

    async fn clear_inlined_data(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_inlined_data(table_id).await
    }

    async fn clear_inlined_data_and_deletes(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_inlined_data_and_deletes(table_id).await
    }

    async fn commit_on_conflict_deletions_and_clear_inlined(
        &self,
        delete_files: Vec<DeleteFile>,
        table_id: &str,
        insert_pk_bytes_list: Vec<Vec<u8>>,
        insert_sequence: i64,
        snapshot_sequence: Option<SnapshotSequenceCommit>,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .commit_on_conflict_deletions_and_clear_inlined(
                delete_files,
                table_id,
                insert_pk_bytes_list,
                insert_sequence,
                snapshot_sequence,
            )
            .await
    }

    async fn add_inlined_delete(&self, delete: InlinedDelete) -> CatalogResult<String> {
        let _change = self.admit_change()?;
        self.inner.add_inlined_delete(delete).await
    }

    async fn mark_inlined_delete_published(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .mark_inlined_delete_published(table_id, inlined_id)
            .await
    }

    async fn mark_inlined_delete_unpublished(
        &self,
        table_id: &str,
        inlined_id: &str,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .mark_inlined_delete_unpublished(table_id, inlined_id)
            .await
    }

    async fn publish_orphan_inlined_deletes(&self, table_id: &str) -> CatalogResult<u64> {
        let _change = self.admit_change()?;
        self.inner.publish_orphan_inlined_deletes(table_id).await
    }

    async fn get_unpublished_inlined_delete_ids(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<String>> {
        self.inner
            .get_unpublished_inlined_delete_ids(table_id)
            .await
    }

    async fn commit_inlined_mutation(
        &self,
        table_id: &str,
        updated_data: Vec<InlinedData>,
        deleted_inlined_ids: Vec<String>,
        data: Vec<InlinedData>,
        assigned_sequence: i64,
        delete_files: Vec<DeleteFile>,
    ) -> CatalogResult<Option<i64>> {
        let _change = self.admit_change()?;
        self.inner
            .commit_inlined_mutation(
                table_id,
                updated_data,
                deleted_inlined_ids,
                data,
                assigned_sequence,
                delete_files,
            )
            .await
    }

    async fn get_inlined_deletes(&self, table_id: &str) -> CatalogResult<Vec<InlinedDelete>> {
        self.inner.get_inlined_deletes(table_id).await
    }

    async fn get_published_inlined_deletes(
        &self,
        table_id: &str,
    ) -> CatalogResult<Vec<InlinedDelete>> {
        self.inner.get_published_inlined_deletes(table_id).await
    }

    async fn clear_inlined_deletes(&self, table_id: &str) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner.clear_inlined_deletes(table_id).await
    }

    async fn shutdown(&self) -> CatalogResult<()> {
        self.inner.shutdown().await
    }

    async fn checkpoint_wal(&self) -> CatalogResult<()> {
        self.inner.checkpoint_wal().await
    }

    async fn incremental_vacuum(&self) -> CatalogResult<u64> {
        self.inner.incremental_vacuum().await
    }

    async fn drop_table(&self, table_name: &str) -> CatalogResult<bool> {
        let _change = self.admit_change()?;
        self.inner.drop_table(table_name).await
    }

    async fn export_dataset_slice(
        &self,
        dataset_name: &str,
        data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<crate::metastore::snapshot::DatasetMetastoreSlice> {
        self.inner
            .export_dataset_slice(dataset_name, data_dir_anchor)
            .await
    }

    async fn import_dataset_slice(
        &self,
        slice: &crate::metastore::snapshot::DatasetMetastoreSlice,
        data_dir_anchor: &std::path::Path,
    ) -> CatalogResult<()> {
        let _change = self.admit_change()?;
        self.inner
            .import_dataset_slice(slice, data_dir_anchor)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn admission() -> Arc<WriteAdmission> {
        WriteAdmission::new(
            Arc::new(AtomicBool::new(false)),
            Arc::new(tokio::sync::watch::channel(false).0),
        )
    }

    fn refused(result: &Result<WritePermit>) -> bool {
        matches!(result, Err(Error::WriteConflict { table }) if table == "t")
    }

    fn maintenance_closed(admission: &WriteAdmission) -> (bool, bool) {
        (
            admission.maintenance_closed.load(Ordering::SeqCst),
            *admission.maintenance_close.borrow(),
        )
    }

    /// Polls `done` until it holds, failing after a bounded wait.
    async fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "{what}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// A take-over of `next` over `hand_over` on a task of its own, which ends
    /// the open's turn as soon as the take-over returns.
    fn spawn_take_over(
        hand_over: &Arc<HandOver>,
        next: &Arc<WriteAdmission>,
    ) -> tokio::task::JoinHandle<()> {
        let (hand_over, next) = (Arc::clone(hand_over), Arc::clone(next));
        tokio::spawn(async move { drop(hand_over.take_over(&next).await) })
    }

    /// Whether `task` is still running after a short wait. Only a task that
    /// must not end yet is checked this way: one that ends wrongly fails it.
    async fn still_pending(task: &mut tokio::task::JoinHandle<()>) -> bool {
        tokio::time::timeout(Duration::from_millis(50), task)
            .await
            .is_err()
    }

    /// A take-over waits for the write the replaced admission let in, closes
    /// it to new writes and new catalog changes at once, and once the write
    /// ended stops the replaced instance's maintenance; the new admission
    /// writes.
    #[tokio::test]
    async fn a_take_over_waits_for_the_admitted_write_and_refuses_new_ones() {
        let hand_over = Arc::new(HandOver::default());
        let first = admission();
        drop(hand_over.take_over(&first).await);
        let running = first.admit("t").expect("the first instance writes");

        let second = admission();
        let mut taking = spawn_take_over(&hand_over, &second);
        eventually("the take-over closes the first admission", || {
            first.is_closed()
        })
        .await;
        let new_write = first.admit("t");
        let change_during = first.enter_change().is_some();
        let waited = still_pending(&mut taking).await;
        let maintenance_during = maintenance_closed(&first);
        drop(running);
        taking
            .await
            .expect("the take-over ends once the write ends");
        let change_after = first.enter_change().is_some();
        assert_eq!(
            (
                refused(&new_write),
                change_during,
                waited,
                maintenance_during,
                change_after,
                maintenance_closed(&first),
                second.admit("t").is_ok(),
            ),
            (true, true, true, (false, false), false, (true, true), true),
            "(a new write is refused, a change beside the running write is let through, the \
             take-over waits for the write, the first instance's maintenance stays open while \
             it waits, no change is let through once the write ended, the first instance's \
             maintenance is then closed and woken, the second instance writes)"
        );
    }

    /// Until the replacement changes the table or has opened, the instance it
    /// took over from is handed over but not replaced.
    #[tokio::test]
    async fn an_instance_is_replaced_once_the_next_changes_the_table_or_has_opened() {
        type Act = fn(&Arc<WriteAdmission>, Opening);
        let acts: [(&str, Act); 3] = [
            ("a write", |next, _opening| {
                drop(next.admit("t").expect("the next instance writes"));
            }),
            ("a change", |next, _opening| {
                drop(next.enter_change().expect("the next instance changes"));
            }),
            ("the open", |_, opening| opening.completed()),
        ];
        for (what, act) in acts {
            let hand_over = HandOver::default();
            let (first, second) = (admission(), admission());
            drop(hand_over.take_over(&first).await);
            assert!(!first.is_closed(), "{what}: before");
            let opening = hand_over.take_over(&second).await;
            assert!(first.is_closed(), "{what}: taken over");
            drop(second.enter_change_that_keeps_rows().expect("a change"));
            assert!(!first.is_replaced(), "{what}: taken over");
            act(&second, opening);
            assert!(first.is_replaced(), "{what}: after");
            assert!(!second.is_replaced(), "{what}: the next");
        }
    }

    /// Opens that fail before they change anything replace no instance, and the
    /// one that succeeds replaces the instance the first of them took over from.
    #[tokio::test]
    async fn the_open_that_succeeds_replaces_what_failed_ones_took_over() {
        let hand_over = HandOver::default();
        let first = admission();
        drop(hand_over.take_over(&first).await);
        for _ in 0..3 {
            let failed = admission();
            drop(hand_over.take_over(&failed).await);
            assert!(!first.is_replaced(), "after a failed open");
            // The instance, and at most the failed open before this one.
            assert!(failed.predecessors.lock().len() <= 2);
        }
        let last = admission();
        hand_over.take_over(&last).await.completed();
        assert!(first.is_replaced());
        assert!(!last.is_replaced());
    }

    /// A catalog change let in beside the last write keeps the take-over
    /// waiting after that write ends, until the change returns; once the
    /// writes have ended, no other change is let in meanwhile.
    #[tokio::test]
    async fn a_change_beside_the_last_write_holds_the_take_over_until_it_returns() {
        let hand_over = Arc::new(HandOver::default());
        let first = admission();
        drop(hand_over.take_over(&first).await);
        let write = first.admit("t").expect("the first instance writes");
        let change = first
            .enter_change()
            .expect("a change beside the write is let in");
        let mut taking = spawn_take_over(&hand_over, &admission());
        eventually("the take-over closes the first admission", || {
            first.is_closed()
        })
        .await;
        drop(write);
        let waited_for_change = still_pending(&mut taking).await;
        let other_change = first.enter_change().is_some();
        drop(change);
        taking
            .await
            .expect("the take-over ends once the change returns");
        assert_eq!(
            (waited_for_change, other_change),
            (true, false),
            "(the take-over waits for the change after the last write ended, no other change \
             is let in once the writes ended)"
        );
    }

    /// A write nested in an admitted one is part of it, even once a take-over
    /// closed the admission, so the outer write is never cut in half; a write
    /// outside it is refused, and so is one in a task it spawned that took no
    /// permit, while a permit taken within it and moved into the task is
    /// part of it.
    #[tokio::test]
    async fn a_nested_write_is_part_of_its_outer_write() {
        let hand_over = Arc::new(HandOver::default());
        let first = admission();
        drop(hand_over.take_over(&first).await);
        let outer = first.admit("t").expect("the outer write is admitted");
        let mut taking = spawn_take_over(&hand_over, &admission());
        eventually("the take-over closes the first admission", || {
            first.is_closed()
        })
        .await;
        let nested = outer.within(async { first.admit("t").map(|_| ()) }).await;
        let other = first.admit("t");
        let spawned = outer
            .within(async {
                let first = Arc::clone(&first);
                tokio::spawn(async move { first.admit("t").map(|_| ()) })
                    .await
                    .expect("the spawned task ran")
            })
            .await;
        // A permit taken within the outer write and moved into a task keeps
        // the take-over waiting after the outer write ends.
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let carried = outer
            .within(async { first.admit("t") })
            .await
            .map(|permit| {
                tokio::spawn(async move {
                    let _permit = permit;
                    released.await.ok();
                })
            });
        drop(outer);
        let waited_for_carried = still_pending(&mut taking).await;
        release.send(()).ok();
        if let Ok(task) = carried {
            task.await.expect("the task holding the carried permit ran");
        }
        taking
            .await
            .expect("the take-over ends once the carried permit drops");
        assert_eq!(
            (
                nested.is_ok(),
                refused(&other),
                matches!(spawned, Err(Error::WriteConflict { .. })),
                waited_for_carried,
            ),
            (true, true, true, true),
            "(the nested write is admitted, a write outside it is refused, a task the outer \
             write spawned without a permit is refused, a permit carried into a task holds \
             the take-over)"
        );
    }

    /// A take-over cancelled while it waits admits writes on the instance it
    /// closed again and leaves its own admission out, so the next take-over
    /// finds that instance writing, closes it and waits for its writes.
    #[tokio::test]
    async fn a_take_over_cancelled_while_it_waits_reopens_the_writes_it_closed() {
        let hand_over = Arc::new(HandOver::default());
        let first = admission();
        drop(hand_over.take_over(&first).await);
        let running = first.admit("t").expect("the first instance writes");
        let cancelled = admission();
        let taking = spawn_take_over(&hand_over, &cancelled);
        eventually("the take-over closes the first admission", || {
            first.is_closed()
        })
        .await;
        taking.abort();
        let aborted = taking.await.is_err_and(|error| error.is_cancelled());
        let reopened = first.admit("t");
        let reopened_admitted = reopened.is_ok();
        let registered_after_cancel = hand_over.admissions.lock().len();

        let third = admission();
        let mut taking_third = spawn_take_over(&hand_over, &third);
        eventually("the next take-over closes the first admission", || {
            first.is_closed()
        })
        .await;
        let third_waited = still_pending(&mut taking_third).await;
        drop(reopened);
        drop(running);
        taking_third
            .await
            .expect("the next take-over ends once the writes end");
        assert_eq!(
            (
                aborted,
                reopened_admitted,
                registered_after_cancel,
                third_waited,
                refused(&first.admit("t")),
                maintenance_closed(&first),
                third.admit("t").is_ok(),
                hand_over.admissions.lock().len(),
            ),
            (true, true, 1, true, true, (true, true), true, 1),
            "(the take-over was cancelled, only the first admission stayed registered and it \
             admitted a write again, the next take-over waited for the first instance's \
             writes, then the first is closed with its maintenance, the third writes and is \
             the only one registered)"
        );
    }

    /// A take-over can still be cancelled after the last write it waits for has
    /// ended: the instance it closed writes again, and only one that opens
    /// replaces it.
    #[tokio::test]
    async fn a_take_over_cancelled_after_the_last_write_ended_replaces_nothing() {
        let hand_over = Arc::new(HandOver::default());
        let first = admission();
        drop(hand_over.take_over(&first).await);
        let running = first.admit("t").expect("the first instance writes");
        let taking = spawn_take_over(&hand_over, &admission());
        eventually("the take-over closes the first admission", || {
            first.is_closed()
        })
        .await;
        drop(running);
        let replaced_while_waiting = first.is_replaced();
        taking.abort();
        let aborted = taking.await.is_err_and(|error| error.is_cancelled());
        let admits_again = first.admit("t").is_ok();
        let replaced_after_the_cancel = first.is_replaced();
        hand_over.take_over(&admission()).await.completed();
        assert_eq!(
            (
                aborted,
                replaced_while_waiting,
                admits_again,
                replaced_after_the_cancel,
                first.is_replaced()
            ),
            (true, false, true, false, true)
        );
    }

    /// Opens over the same pins take turns: a take-over waits until the open
    /// before it returns, without closing the instance that open makes, and
    /// then takes over from it.
    #[tokio::test]
    async fn opens_over_the_same_pins_take_turns() {
        let hand_over = Arc::new(HandOver::default());
        let first = admission();
        let first_open = hand_over.take_over(&first).await;
        let second = admission();
        let mut taking = spawn_take_over(&hand_over, &second);
        let waited_for_open = still_pending(&mut taking).await;
        let first_writes_meanwhile = first.admit("t").map(drop).is_ok();
        drop(first_open);
        taking
            .await
            .expect("the take-over runs once the first open returned");
        assert_eq!(
            (
                waited_for_open,
                first_writes_meanwhile,
                refused(&first.admit("t")),
                second.admit("t").is_ok(),
            ),
            (true, true, true, true),
            "(the second take-over waited for the first open, the first instance wrote \
             meanwhile, then the first is closed and the second writes)"
        );
    }

    /// Writes, catalog changes and a take-over racing from many tasks: once
    /// the take-over has returned, nothing of the replaced admission runs, and
    /// nothing is let in after it. Seeded, so a failure replays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn nothing_runs_on_a_replaced_admission_once_the_take_over_returns() {
        /// `SplitMix64`: enough to vary the interleavings, replayable from its seed.
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = self.0;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                z ^ (z >> 31)
            }
            fn below(&mut self, bound: u64) -> u64 {
                self.next() % bound
            }
        }
        let seed = std::env::var("HAND_OVER_SEED")
            .ok()
            .and_then(|seed| seed.parse().ok())
            .unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |elapsed| elapsed.as_secs())
            });
        eprintln!("seed {seed} (replay with HAND_OVER_SEED={seed})");
        let mut refused_after_return = 0_usize;
        for round in 0..200_u64 {
            let mut rng = Rng(seed.wrapping_add(round));
            let hand_over = Arc::new(HandOver::default());
            let first = admission();
            drop(hand_over.take_over(&first).await);
            let taken_over = Arc::new(AtomicBool::new(false));
            let violations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let refusals = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut tasks = Vec::new();
            for _ in 0..8 {
                let (first, taken_over, violations, refusals) = (
                    Arc::clone(&first),
                    Arc::clone(&taken_over),
                    Arc::clone(&violations),
                    Arc::clone(&refusals),
                );
                let steps: Vec<(bool, u64)> = (0..20)
                    .map(|_| (rng.below(2) == 0, rng.below(50)))
                    .collect();
                tasks.push(tokio::spawn(async move {
                    for (write, micros) in steps {
                        // Read before the attempt: an attempt that starts after
                        // the take-over returned must be refused.
                        let after_return = taken_over.load(Ordering::SeqCst);
                        let entered = if write {
                            first.admit("t").ok().map(drop).is_some()
                        } else {
                            first.enter_change().map(drop).is_some()
                        };
                        if after_return {
                            if entered {
                                violations.fetch_add(1, Ordering::SeqCst);
                            } else {
                                refusals.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        tokio::time::sleep(Duration::from_micros(micros)).await;
                    }
                }));
            }
            tokio::time::sleep(Duration::from_micros(rng.below(200))).await;
            let second = admission();
            drop(hand_over.take_over(&second).await);
            let running_at_return = first.state.lock().drained();
            taken_over.store(true, Ordering::SeqCst);
            for task in tasks {
                task.await.expect("a racing task ran");
            }
            refused_after_return += refusals.load(Ordering::SeqCst);
            assert_eq!(
                (running_at_return, violations.load(Ordering::SeqCst)),
                (true, 0),
                "seed {seed}, round {round}: (nothing ran when the take-over returned, \
                 nothing was let in after it)"
            );
        }
        // The check above counts only attempts made after the take-over
        // returned: some must have been made, or it checked nothing.
        assert!(
            refused_after_return > 0,
            "seed {seed}: no attempt was made after a take-over returned"
        );
    }
}
