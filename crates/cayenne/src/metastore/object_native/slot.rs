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

//! State slots and transaction reservations.

use super::{super::state_reader::DatasetStateReader, Domain, Head, Inner, Stop, subject};
use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use std::sync::Arc;
use tokio::sync::Notify;

// The slot transfers ownership, so storage I/O never holds a mutex guard.
// A cancelled operation returns its state, including any uncertainty marker.
pub(super) struct StateSlot {
    pub(super) inner: Mutex<Option<Inner>>,
    pub(super) available: Notify,
    /// The head writer is lent to a commit in flight
    /// ([`super::group_commit`]). Meanwhile only a caller that buffers, and the
    /// group flush, take the state; every other caller waits for the commit.
    pub(super) lending: std::sync::atomic::AtomicBool,
    /// The log commits every change when it is made, so no caller only
    /// buffers, and none takes the state while the writer is lent.
    pub(super) immediate: bool,
    /// Held by a transaction across datasets from its `Prepare` to its
    /// `Resolve`: every other caller waits, so nothing on this log is refused
    /// by the reservation.
    pub(super) reserved: std::sync::atomic::AtomicBool,
    /// The committed state as of the last lease returned while the log served
    /// reads, or `None` while it serves none. Reads load it without taking the
    /// state, so a read never waits for a lease holder's storage I/O, and never
    /// sees a change that has not committed: a change applied to the lease's
    /// state reaches it only once its commit is accepted
    /// ([`Inner::readers_state`]).
    pub(super) published: ArcSwapOption<DatasetStateReader>,
    /// The lease's state with every buffered change applied, published with
    /// [`Self::published`], for a write's own view of the rows it rewrites
    /// ([`crate::catalog::read_buffered`]).
    pub(super) published_buffered: ArcSwapOption<DatasetStateReader>,
    /// Whether [`Self::published`] is a replica's state, which may lack the
    /// writer's latest commits until the replica follows them. Set before
    /// publishing replica state and cleared after publishing writer state.
    pub(super) replica: std::sync::atomic::AtomicBool,
    /// The generation this process writes the log at as of the last lease
    /// returned, or 0 while it does not write it or the log is stopped
    /// ([`super::Domain::published_writer_generation`]). Read without taking the state, so a
    /// check of who writes the log never waits for a commit in flight.
    pub(super) writer_generation: std::sync::atomic::AtomicU64,
    /// Notified whenever a lease is returned to a log that serves reads, so a
    /// read waiting for a stopped log to read its state back checks again.
    pub(super) serving: Notify,
    /// While the log, as of the last lease returned, is reading its state back
    /// (stopped by a commit whose outcome is unknown, or by a fence whose
    /// committed state is not reloaded yet): the stopped log's error message
    /// and how long a read waits for the read-back. A read bounds even its wait
    /// for the state by it, since the recovery holds the state across storage
    /// requests that may hang.
    pub(super) reading_back: Mutex<Option<(Stop, String, std::time::Duration)>>,
    /// Blobs uploaded without the state, which a commit is still to name: the
    /// orphan sweep counts them as named ([`super::domain::BlobHolds`]). Kept
    /// here, not in the state, so a reload of the state keeps them.
    pub(super) held_blobs: Arc<super::domain::BlobHolds>,
    /// Runs in [`Self::published`] between its reservation check and its load,
    /// so a test can take a reservation there.
    #[cfg(test)]
    pub(super) before_load: Mutex<Option<SlotHook>>,
    /// Runs in [`Self::publish`] between publishing the role and state.
    #[cfg(test)]
    pub(super) between_role_and_state: Mutex<Option<SlotHook>>,
    /// Runs after a takeover opens the data-write gate.
    #[cfg(test)]
    pub(super) after_writer_gate_open: Mutex<Option<SlotHook>>,
    /// Runs in a group commit's return of the head writer, after its outcome
    /// is recorded and before its lease is returned.
    #[cfg(test)]
    pub(super) in_commit_return: Mutex<Option<SlotHook>>,
    /// Awaited by a group commit's task right after it returned the state, so
    /// a test can hold the task there while another commit starts.
    #[cfg(test)]
    pub(super) after_commit_return: Mutex<Option<futures::future::BoxFuture<'static, ()>>>,
    /// Awaited by [`super::Domain::snapshot_listing`] after it read a
    /// snapshot's files from a state, before it stamps them, so a test can
    /// land a commit there.
    #[cfg(test)]
    pub(super) after_listing_read: Mutex<Option<futures::future::BoxFuture<'static, ()>>>,
}
#[cfg(test)]
pub(super) type SlotHook = Box<dyn FnOnce(&StateSlot) + Send>;
pub(super) struct StateLease<'a> {
    slot: &'a Arc<StateSlot>,
    inner: Option<Inner>,
}
impl StateSlot {
    /// Whether the log is reading its state back, after a commit whose outcome
    /// it does not know or another instance's takeover: a read or commit
    /// through it waits for that, up to
    /// [`super::NativeCatalogConfig::read_back_wait`]. Waits for nothing.
    pub(super) fn reads_state_back(&self) -> bool {
        self.reading_back.lock().is_some()
    }

    /// The state. Inside a deferred scope a caller only buffers, which a
    /// commit in flight allows; any other caller may need the head writer,
    /// and waits until the commit in flight returns it.
    pub(super) async fn take(self: &Arc<Self>) -> StateLease<'_> {
        let buffers_only = !self.immediate && crate::catalog::commits_deferred();
        let mut lease = self.take_as(false, buffers_only).await;
        lease.enter_held_view().await;
        lease
    }

    /// The state for the transaction holding the reservation, which commits.
    pub(super) async fn take_reserved(self: &Arc<Self>) -> StateLease<'_> {
        self.take_as(true, false).await
    }

    /// The state even while a commit is in flight, for the group flush and the
    /// commit's own return of the writer.
    pub(super) async fn take_for_flush(self: &Arc<Self>) -> StateLease<'_> {
        self.take_as(false, true).await
    }

    /// Mark the head writer lent to a commit in flight.
    fn begin_lending(&self) {
        self.lending
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Mark the head writer lent to a commit in flight until the returned
    /// guard drops, even by a panic or a cancelled task: a writer whose
    /// lending never ended would keep every caller but the group flush
    /// waiting for good. The commit drops it while it holds the state again:
    /// the flag does not tell one commit's lending from the next one's.
    pub(super) fn lend(self: &Arc<Self>) -> Lending {
        self.begin_lending();
        Lending(Arc::clone(self))
    }

    /// The commit in flight returned the head writer: wake the callers that
    /// waited for it.
    fn end_lending(&self) {
        self.lending
            .store(false, std::sync::atomic::Ordering::Release);
        self.available.notify_waiters();
    }

    async fn take_as(self: &Arc<Self>, holder: bool, during_flight: bool) -> StateLease<'_> {
        use std::sync::atomic::Ordering;
        loop {
            let notified = self.available.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // Checked under the state's lock, with the take: lending and the
            // reservation are only ever set while their setter holds the state,
            // which it returns under this lock. Checked before taking the lock,
            // a commit could start and return the state in between, and a
            // caller that must wait for it would take the state anyway.
            let inner = {
                let mut state = self.inner.lock();
                let flight_allows = during_flight || !self.lending.load(Ordering::Acquire);
                if flight_allows && (holder || !self.reserved.load(Ordering::Acquire)) {
                    state.take()
                } else {
                    None
                }
            };
            if let Some(inner) = inner {
                return StateLease {
                    slot: self,
                    inner: Some(inner),
                };
            }
            notified.await;
        }
    }

    /// The published state, unless a transaction across datasets holds the
    /// reservation: its tables are read once it resolves, as every other caller
    /// waits for it. The reservation is checked again after the load, because
    /// one taken in between may already have published this dataset's resolved
    /// state while the transaction still holds its other participants. A state
    /// published under a reservation is stored after the reservation is taken,
    /// so a load that returns it sees the reservation on the second check.
    pub(super) fn published(&self) -> Option<Arc<DatasetStateReader>> {
        self.load_published(&self.published)
    }

    /// [`Self::published`] with every buffered change applied, for
    /// [`crate::catalog::read_buffered`].
    pub(super) fn published_buffered(&self) -> Option<Arc<DatasetStateReader>> {
        self.load_published(&self.published_buffered)
    }

    fn load_published(
        &self,
        state: &ArcSwapOption<DatasetStateReader>,
    ) -> Option<Arc<DatasetStateReader>> {
        use std::sync::atomic::Ordering;
        if self.reserved.load(Ordering::Acquire) {
            return None;
        }
        #[cfg(test)]
        if let Some(hook) = self.before_load.lock().take() {
            hook(self);
        }
        let published = state.load_full();
        if self.reserved.load(Ordering::Acquire) {
            return None;
        }
        published
    }

    /// [`Self::published`], when it is the state of the instance that writes
    /// the log. The role is checked again after the state load, so a change to
    /// replica cannot make its state appear to be the writer's. A change to
    /// writer publishes its state before exposing that role.
    pub(super) fn published_by_writer(&self) -> Option<Arc<DatasetStateReader>> {
        use std::sync::atomic::Ordering;
        if self.replica.load(Ordering::Acquire) {
            return None;
        }
        let published = self.published();
        if self.replica.load(Ordering::Acquire) {
            return None;
        }
        published
    }

    /// Publish `inner`'s state for reads, or withdraw it while the log serves
    /// none. The lease's state is shared, not copied: a change replaces the state
    /// with a new one ([`Inner::apply_next`]), so a state that changed is never
    /// the one already published, and a lease that changed nothing publishes
    /// nothing.
    fn publish(&self, inner: &Inner) {
        // A writer lent to a commit in flight keeps the generation it had
        // until the commit returns it.
        if !matches!(inner.head, Head::Lent) {
            self.writer_generation.store(
                inner.writer_generation(),
                std::sync::atomic::Ordering::Release,
            );
        }
        *self.reading_back.lock() = match inner.stop {
            Some(stop @ (Stop::Unresolved | Stop::Fenced)) => {
                Some((stop, inner.stop_message(stop), inner.config.read_back_wait))
            }
            _ => None,
        };
        if !matches!(inner.stop, None | Some(Stop::Replica)) {
            self.published.store(None);
            self.published_buffered.store(None);
            return;
        }
        // Wakes reads waiting for the log to serve again; the lease is returned
        // after this, so a woken read that takes it sees this state.
        self.serving.notify_waiters();
        let committed = inner.readers_state();
        let state_changed = !self
            .published
            .load()
            .as_ref()
            .is_some_and(|published| Arc::ptr_eq(published, committed));
        if !self
            .published_buffered
            .load()
            .as_ref()
            .is_some_and(|published| Arc::ptr_eq(published, &inner.reader))
        {
            self.published_buffered
                .store(Some(Arc::clone(&inner.reader)));
        }
        if matches!(inner.head, Head::Replica(_) | Head::ReplicatedCopy) || inner.overtaken() {
            self.replica
                .store(true, std::sync::atomic::Ordering::Release);
            #[cfg(test)]
            if let Some(hook) = self.between_role_and_state.lock().take() {
                hook(self);
            }
            if state_changed {
                self.published.store(Some(Arc::clone(committed)));
            }
        } else {
            if state_changed {
                self.published.store(Some(Arc::clone(committed)));
            }
            #[cfg(test)]
            if let Some(hook) = self.between_role_and_state.lock().take() {
                hook(self);
            }
            self.replica
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    /// Wait for the reservation and hold it until the returned guard drops.
    pub(super) async fn reserve(self: &Arc<Self>) -> Reservation<'_> {
        use std::sync::atomic::Ordering;
        // Never during a commit in flight, even in a deferred scope: the
        // commit's return of the head writer waits for no reservation, and
        // the reservation holder's own take waits for that return.
        let lease = self.take_as(false, false).await;
        self.reserved.store(true, Ordering::Release);
        drop(lease);
        Reservation { slot: self }
    }

    /// Whether a transaction across datasets of this process holds the log.
    pub(super) fn is_reserved(&self) -> bool {
        self.reserved.load(std::sync::atomic::Ordering::Acquire)
    }

    fn release(&self) {
        self.reserved
            .store(false, std::sync::atomic::Ordering::Release);
        self.available.notify_waiters();
    }
}
/// Ends the lending of the head writer when dropped ([`StateSlot::lend`]).
pub(super) struct Lending(Arc<StateSlot>);
impl Drop for Lending {
    fn drop(&mut self) {
        self.0.end_lending();
    }
}
pub(super) struct Reservation<'a> {
    slot: &'a StateSlot,
}
impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.slot.release();
    }
}
/// A domain's reservation held through its `Arc`, so a transaction whose
/// outcome is not yet recorded keeps it after its coordinator returns.
pub(super) struct HeldReservation(pub(super) Arc<Domain>);
impl HeldReservation {
    pub(super) async fn take(domain: &Arc<Domain>) -> Self {
        std::mem::forget(domain.inner.reserve().await);
        Self(Arc::clone(domain))
    }
}
impl Drop for HeldReservation {
    fn drop(&mut self) {
        self.0.inner.release();
    }
}
impl std::ops::Deref for StateLease<'_> {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        match &self.inner {
            Some(inner) => inner,
            None => unreachable!("a catalog state lease owns its state until drop"),
        }
    }
}
impl std::ops::DerefMut for StateLease<'_> {
    fn deref_mut(&mut self) -> &mut Inner {
        match &mut self.inner {
            Some(inner) => inner,
            None => unreachable!("a catalog state lease owns its state until drop"),
        }
    }
}
impl Drop for StateLease<'_> {
    fn drop(&mut self) {
        // A commit that did not finish, including one whose caller was cancelled,
        // leaves the log stopped; a background task brings it back.
        if let Some(inner) = self.inner.as_mut() {
            inner.leave_held_view();
            self.slot.publish(inner);
            if inner.needs_recovery()
                && let Ok(runtime) = tokio::runtime::Handle::try_current()
            {
                inner.recovering = true;
                runtime.spawn(recover_in_background(Arc::downgrade(self.slot)));
            }
        }
        *self.slot.inner.lock() = self.inner.take();
        // Every waiter re-checks: one may wait on the reservation, not the state.
        self.slot.available.notify_waiters();
    }
}

/// Bring a stopped log back: an unresolved commit by reopening the log and
/// resuming from what committed, a fenced one by reloading the committed state
/// for its reads. Retries with a doubling wait until it succeeds or the catalog
/// is dropped.
async fn recover_in_background(slot: std::sync::Weak<StateSlot>) {
    let mut attempt: u32 = 0;
    loop {
        let Some(strong) = slot.upgrade() else {
            return;
        };
        let (delay, done) = {
            // Past a transaction's reservation: only the reservation's holder
            // commits while it is held, so a stopped log is its holder's, and the
            // holder may be waiting for this very recovery to learn its outcome.
            let mut lease = strong.take().await;
            let delay = lease.config.retry_delay;
            match lease.recover().await {
                Ok(()) => {
                    lease.recovering = false;
                    (delay, true)
                }
                Err(error) => {
                    let wait = delay.saturating_mul(2_u32.saturating_pow(attempt.min(6)));
                    tracing::warn!(
                        "{}",
                        recovery_retry_message(&lease.dataset, &error.to_string(), wait)
                    );
                    (wait, false)
                }
            }
        };
        drop(strong);
        if done {
            return;
        }
        attempt = attempt.saturating_add(1);
        tokio::time::sleep(delay).await;
    }
}

/// Logged each time reading the state back fails.
fn recovery_retry_message(dataset: &str, cause: &str, wait: std::time::Duration) -> String {
    format!(
        "{} could not read its state back after an unconfirmed change, so it still accepts no change; it retries in {} ms. Check that the state location is reachable. Cause: {cause}",
        subject(dataset),
        wait.as_millis()
    )
}

#[cfg(test)]
mod tests {
    use super::{ArcSwapOption, DatasetStateReader, Mutex, Notify, StateSlot};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn reader() -> Arc<DatasetStateReader> {
        Arc::new(DatasetStateReader::from_state(
            cayenne_metastore_actions::state::DatasetState::default(),
            Arc::new(object_store::memory::InMemory::new()),
            object_store::path::Path::from("catalog"),
        ))
    }

    /// A reservation taken after a read checked for one, which publishes this
    /// dataset's resolved state before the read loads it, keeps the read from
    /// returning that state until the reservation is released.
    #[test]
    fn a_read_does_not_return_a_state_published_under_a_reservation() {
        let before = reader();
        let resolved = reader();
        let slot = StateSlot {
            held_blobs: Arc::default(),
            inner: Mutex::new(None),
            available: Notify::new(),
            reserved: AtomicBool::new(false),
            published: ArcSwapOption::from(Some(Arc::clone(&before))),
            published_buffered: ArcSwapOption::from(Some(Arc::clone(&before))),
            lending: AtomicBool::new(false),
            immediate: false,
            replica: AtomicBool::new(false),
            writer_generation: std::sync::atomic::AtomicU64::new(0),
            serving: Notify::new(),
            reading_back: Mutex::new(None),
            before_load: Mutex::new(None),
            between_role_and_state: Mutex::new(None),
            after_writer_gate_open: Mutex::new(None),
            in_commit_return: Mutex::new(None),
            after_commit_return: Mutex::new(None),
            #[cfg(test)]
            after_listing_read: Mutex::new(None),
        };
        let published = Arc::clone(&resolved);
        *slot.before_load.lock() = Some(Box::new(move |slot: &StateSlot| {
            slot.reserved.store(true, Ordering::Release);
            slot.published.store(Some(published));
        }));
        assert!(
            slot.published().is_none(),
            "a read that loaded the state while a reservation was held returned it"
        );
        slot.release();
        let after = slot
            .published()
            .expect("the state once the reservation is released");
        assert!(Arc::ptr_eq(&after, &resolved));
    }
}
