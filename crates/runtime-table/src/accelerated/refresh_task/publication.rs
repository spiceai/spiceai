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

//! Keeping results cached before a refresh out of the caches while the refresh
//! publishes its rows.
//!
//! A refresh makes its rows readable when the accelerator commits, and its search
//! indexes when they commit after that, but the plans and search caches learn of
//! it only from [`cache::Caching::invalidate_for_refresh`], which runs once the
//! refresh has returned. A result cached before the refresh would be served in
//! between. A [`PublicationFence`] holds a [`cache::RefreshPublication`] from before
//! the first row can become readable until the write returns, so in that window
//! the search cache answers from the accelerator instead. A write that publishes
//! only once its input has ended begins the fence then; any other write begins it
//! before it starts.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use cache::{Caching, RefreshPublication};
use datafusion::common::TableReference;
use tokio::task::{JoinError, JoinHandle};

/// The publication of one refresh write, begun once and ended when dropped or
/// when [`Self::end`] runs.
///
/// Shared between the refresh, which begins it before a write that may publish as
/// it reads and ends it once the write has returned, and the write's input
/// stream, which begins it when the stream ends.
#[derive(Debug, Clone)]
pub(crate) struct PublicationFence {
    inner: Arc<FenceState>,
}

#[derive(Debug)]
struct FenceState {
    caching: Option<Weak<Caching>>,
    tables: Vec<TableReference>,
    publication: parking_lot::Mutex<Fence>,
    /// Set when the write's input has ended: from then on the write only publishes.
    input_ended: AtomicBool,
}

#[derive(Debug, Default)]
enum Fence {
    #[default]
    NotBegun,
    /// Held only to be dropped: dropping it ends the publication.
    Begun {
        _publication: Option<RefreshPublication>,
    },
    Ended,
}

impl PublicationFence {
    /// A fence over `tables`: the dataset and every synchronized child the write
    /// rewrites. Without caching it does nothing.
    pub(crate) fn new(caching: Option<Weak<Caching>>, tables: Vec<TableReference>) -> Self {
        Self {
            inner: Arc::new(FenceState {
                caching,
                tables,
                publication: parking_lot::Mutex::new(Fence::NotBegun),
                input_ended: AtomicBool::new(false),
            }),
        }
    }

    /// Keeps the tables out of the caches until [`Self::end`]. Only the first
    /// call begins; one after [`Self::end`] does nothing, so a stream polled
    /// again after the write returned cannot mark the tables for good.
    pub(crate) fn begin(&self) {
        let mut publication = self.inner.publication.lock();
        if matches!(*publication, Fence::NotBegun) {
            let caching = self.inner.caching.as_ref().and_then(Weak::upgrade);
            *publication = Fence::Begun {
                _publication: caching
                    .map(|caching| caching.begin_refresh_publication(self.inner.tables.clone())),
            };
        }
    }

    /// The write's input has ended: begins the fence, if it has not begun, and
    /// marks the write as only publishing from now on (see [`WriteTask`]).
    pub(crate) fn input_ended(&self) {
        self.inner.input_ended.store(true, Ordering::Release);
        self.begin();
    }

    fn input_has_ended(&self) -> bool {
        self.inner.input_ended.load(Ordering::Acquire)
    }

    /// Records that the tables changed now and lets them back into the caches.
    /// It never begins: a write that ended before its fence began published
    /// nothing, and leaves the caches as they were.
    pub(crate) fn end(&self) {
        let ended = std::mem::replace(&mut *self.inner.publication.lock(), Fence::Ended);
        // Dropped outside the lock: ending takes each cache's clock lock.
        drop(ended);
    }
}

/// A refresh write running on a task of its own: aborted when dropped before its
/// input has ended, and left to finish when dropped after.
///
/// Once the input has ended the write only publishes: the accelerator commits
/// (Cayenne commits an overwrite on a task of its own) and the indexes commit their
/// windows, some on the blocking pool. Aborting the write then would not stop that
/// work. It would only end the fence early, and the caches would serve and store
/// results the commits are about to overtake. So a write cancelled while it publishes
/// runs to its end, and its task, which holds the fence and the accelerator write lock,
/// lets them go only once the write has landed.
pub(crate) struct WriteTask<T> {
    handle: JoinHandle<T>,
    fence: PublicationFence,
}

impl<T> WriteTask<T> {
    pub(crate) fn new(handle: JoinHandle<T>, fence: PublicationFence) -> Self {
        Self { handle, fence }
    }
}

impl<T> Future for WriteTask<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.handle).poll(cx)
    }
}

impl<T> Drop for WriteTask<T> {
    fn drop(&mut self) {
        if !self.fence.input_has_ended() {
            self.handle.abort();
        }
    }
}

/// Begins a publication of `table` in `caching`, if it is still there.
fn begin(caching: Option<&Weak<Caching>>, table: &TableReference) -> Option<RefreshPublication> {
    caching
        .and_then(Weak::upgrade)
        .map(|caching| caching.begin_refresh_publication(vec![table.clone()]))
}

impl super::RefreshTask {
    /// A change batch is about to be handed to the sink, which writes it and its
    /// indexes in the background: keep the dataset out of the search cache until the
    /// batches handed over so far have published.
    pub(super) fn change_submitted(&self, caching: Option<&Weak<Caching>>) {
        let mut open = self.change_publication.lock();
        if open.is_none() {
            *open = begin(caching, &self.dataset_name);
        }
    }

    /// A group of change batches has published. `changed` says whether any of them
    /// changed rows, and `in_flight` whether batches handed over after them are still
    /// being written. A group that changed rows records the change now, and the
    /// dataset stays out of the search cache while later batches are in flight. A
    /// group that changed nothing (heartbeats) records nothing, so the cache keeps
    /// what it had.
    pub(super) fn change_published(
        &self,
        caching: Option<&Weak<Caching>>,
        changed: bool,
        in_flight: bool,
    ) {
        let ended = {
            let mut open = self.change_publication.lock();
            match (changed, in_flight) {
                // Begin the next before ending this one, so the dataset is never out
                // of the mark while batches are in flight.
                (true, true) => std::mem::replace(&mut *open, begin(caching, &self.dataset_name)),
                (true, false) => open.take(),
                (false, true) => None,
                (false, false) => {
                    if let Some(publication) = open.take() {
                        publication.abandon();
                    }
                    None
                }
            }
        };
        // Ended outside the lock: ending takes the cache's clock lock.
        drop(ended);
    }

    /// Takes the change stream's open publication, to end it once the batches
    /// still in flight when the stream stops have published.
    pub(super) fn take_change_publication(&self) -> Option<RefreshPublication> {
        self.change_publication.lock().take()
    }
}

/// The change stream's writes that do not go through its change sink: the bulk
/// append of a first-load snapshot. Dropping the stream does not stop one, so its
/// publication waits for each to end, as it waits for the sink to settle.
#[derive(Default)]
pub(super) struct OutsideWrites(parking_lot::Mutex<Vec<tokio::sync::oneshot::Receiver<()>>>);

impl OutsideWrites {
    /// Registers a write, which has ended once the returned token is dropped.
    pub(super) fn begin(&self) -> tokio::sync::oneshot::Sender<()> {
        let (running, ended) = tokio::sync::oneshot::channel();
        let mut writes = self.0.lock();
        writes.retain_mut(|ended| {
            matches!(
                ended.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
            )
        });
        writes.push(ended);
        running
    }

    /// The writes registered so far, to wait for.
    pub(super) fn take(&self) -> Vec<tokio::sync::oneshot::Receiver<()>> {
        std::mem::take(&mut *self.0.lock())
    }
}

/// Waits until each write in `writes` has ended.
pub(super) async fn outside_writes_ended(writes: Vec<tokio::sync::oneshot::Receiver<()>>) {
    for ended in writes {
        // The token is only ever dropped, so the wait always ends in an error.
        let _ = ended.await;
    }
}

/// Ends the change stream's publication when the stream is dropped part-way.
///
/// A stream that stops on its own hands its open publication to the writes still
/// in flight, and leaves nothing here. A stream dropped part-way (its dataset
/// dropped or reloaded, another instance now writing it, or a panic) drops the
/// observers of the writes its sink admitted, and those writes keep running, as
/// does a snapshot append whose input had ended. The dataset stays out of the
/// search cache until the sink has settled every write admitted before the drop
/// and each of those outside writes has ended.
pub(super) struct ChangeStreamEnd<'a> {
    pub(super) task: &'a super::RefreshTask,
    pub(super) sink: &'a runtime_acceleration::change_sink::ChangeSink,
}

impl Drop for ChangeStreamEnd<'_> {
    fn drop(&mut self) {
        let Some(publication) = self.task.take_change_publication() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let settled = self.sink.settled();
                let outside = self.task.outside_writes.take();
                runtime.spawn(async move {
                    settled.await;
                    outside_writes_ended(outside).await;
                    drop(publication);
                });
            }
            // No runtime is left to run the writes either.
            Err(_) => drop(publication),
        }
    }
}
