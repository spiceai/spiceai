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

//! Experiment-only lock tracing for #17104: records the call site of every
//! holder of a table's visibility lock and listing fence, and logs who holds
//! the lock when an acquisition waits longer than [`SLOW`].

#![expect(
    missing_docs,
    reason = "experiment-only lock tracing for #17104, never merged"
)]

use std::collections::HashMap;
use std::fmt::Write as _;
use std::future::Future;
use std::future::poll_fn;
use std::panic::Location;
use std::pin::pin;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::{
    Mutex, MutexGuard, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock,
    RwLockReadGuard, RwLockWriteGuard, TryLockError,
};

const SLOW: Duration = Duration::from_secs(1);
const MAX_LISTED: usize = 8;

type Site = &'static Location<'static>;

struct Holder {
    site: Site,
    mode: &'static str,
    since: Instant,
}

struct Holders {
    kind: &'static str,
    label: OnceLock<Arc<str>>,
    next: AtomicU64,
    held: parking_lot::Mutex<HashMap<u64, Holder>>,
    waiting: parking_lot::Mutex<HashMap<u64, Holder>>,
}

impl Holders {
    fn new(kind: &'static str) -> Arc<Self> {
        Arc::new(Self {
            kind,
            label: OnceLock::new(),
            next: AtomicU64::new(0),
            held: parking_lot::Mutex::new(HashMap::new()),
            waiting: parking_lot::Mutex::new(HashMap::new()),
        })
    }

    fn label(&self) -> &str {
        self.label.get().map_or("unlabelled", |l| l)
    }

    fn describe(map: &HashMap<u64, Holder>, now: Instant) -> String {
        let mut entries: Vec<&Holder> = map.values().collect();
        entries.sort_by_key(|h| h.since);
        let mut out = String::new();
        for h in entries.iter().take(MAX_LISTED) {
            let _ = write!(
                out,
                "[{} {}:{} {}ms] ",
                h.mode,
                h.site.file(),
                h.site.line(),
                now.saturating_duration_since(h.since).as_millis()
            );
        }
        if entries.len() > MAX_LISTED {
            let _ = write!(out, "(+{} more)", entries.len() - MAX_LISTED);
        }
        out
    }

    async fn acquire<G, F>(self: Arc<Self>, site: Site, mode: &'static str, fut: F) -> Tracked<G>
    where
        F: Future<Output = G>,
    {
        let start = Instant::now();
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let mut fut = pin!(fut);
        if let Poll::Ready(g) = poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await {
            return self.register(id, site, mode, g);
        }
        if let Ok(g) = tokio::time::timeout(SLOW, &mut fut).await {
            return self.register(id, site, mode, g);
        }
        self.waiting.lock().insert(
            id,
            Holder {
                site,
                mode,
                since: start,
            },
        );
        let wait_mark = WaitMark {
            holders: Arc::clone(&self),
            id,
        };
        let now = Instant::now();
        let holders = Self::describe(&self.held.lock(), now);
        let waiters = Self::describe(&self.waiting.lock(), now);
        tracing::warn!(
            "lock_trace: {} '{}' {} at {}:{} waiting >{}ms; holders: {}; waiters: {}",
            self.kind,
            self.label(),
            mode,
            site.file(),
            site.line(),
            SLOW.as_millis(),
            holders,
            waiters
        );
        let g = fut.await;
        drop(wait_mark);
        let waited = start.elapsed();
        let tracked = Arc::clone(&self).register(id, site, mode, g);
        tracing::warn!(
            "lock_trace: {} '{}' {} at {}:{} acquired after {}ms",
            self.kind,
            self.label(),
            mode,
            site.file(),
            site.line(),
            waited.as_millis()
        );
        tracked
    }

    fn register<G>(
        self: Arc<Self>,
        id: u64,
        site: Site,
        mode: &'static str,
        guard: G,
    ) -> Tracked<G> {
        self.held.lock().insert(
            id,
            Holder {
                site,
                mode,
                since: Instant::now(),
            },
        );
        Tracked {
            guard: Some(guard),
            holders: self,
            id,
        }
    }
}

struct WaitMark {
    holders: Arc<Holders>,
    id: u64,
}

impl Drop for WaitMark {
    fn drop(&mut self) {
        self.holders.waiting.lock().remove(&self.id);
    }
}

/// A lock guard that records its holder's call site until dropped.
pub struct Tracked<G> {
    guard: Option<G>,
    holders: Arc<Holders>,
    id: u64,
}

impl<G> Drop for Tracked<G> {
    fn drop(&mut self) {
        let holder = self.holders.held.lock().remove(&self.id);
        drop(self.guard.take());
        let Some(h) = holder else {
            return;
        };
        let held = h.since.elapsed();
        if held >= SLOW {
            tracing::warn!(
                "lock_trace: {} '{}' {} at {}:{} held {}ms",
                self.holders.kind,
                self.holders.label(),
                h.mode,
                h.site.file(),
                h.site.line(),
                held.as_millis()
            );
        }
    }
}

pub type TrackedOwnedMutexGuard = Tracked<OwnedMutexGuard<()>>;
pub type TrackedOwnedWriteGuard = Tracked<OwnedRwLockWriteGuard<()>>;
pub type TrackedOwnedReadGuard = Tracked<OwnedRwLockReadGuard<()>>;
pub type TrackedWriteGuard<'a> = Tracked<RwLockWriteGuard<'a, ()>>;
pub type TrackedReadGuard<'a> = Tracked<RwLockReadGuard<'a, ()>>;
pub type TrackedMutexGuard<'a> = Tracked<MutexGuard<'a, ()>>;

/// A `tokio::sync::Mutex<()>` that records its holders.
pub struct TracedMutex {
    inner: Arc<Mutex<()>>,
    holders: Arc<Holders>,
}

impl TracedMutex {
    #[must_use]
    pub fn new(kind: &'static str) -> Self {
        Self {
            inner: Arc::new(Mutex::new(())),
            holders: Holders::new(kind),
        }
    }

    pub fn set_label(&self, label: &str) {
        let _ = self.holders.label.set(Arc::from(label));
    }

    #[track_caller]
    pub fn lock(&self) -> impl Future<Output = TrackedMutexGuard<'_>> + Send + '_ {
        let site = Location::caller();
        Arc::clone(&self.holders).acquire(site, "lock", self.inner.lock())
    }

    #[track_caller]
    pub fn lock_owned(
        self: Arc<Self>,
    ) -> impl Future<Output = TrackedOwnedMutexGuard> + Send + 'static {
        let site = Location::caller();
        let holders = Arc::clone(&self.holders);
        holders.acquire(site, "lock", Arc::clone(&self.inner).lock_owned())
    }

    /// # Errors
    ///
    /// Returns the inner error when the lock is held.
    #[track_caller]
    pub fn try_lock(&self) -> Result<TrackedMutexGuard<'_>, TryLockError> {
        let site = Location::caller();
        let g = self.inner.try_lock()?;
        let id = self.holders.next.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::clone(&self.holders).register(id, site, "lock", g))
    }

    /// # Errors
    ///
    /// Returns the inner error when the lock is held.
    #[track_caller]
    pub fn try_lock_owned(self: Arc<Self>) -> Result<TrackedOwnedMutexGuard, TryLockError> {
        let site = Location::caller();
        let g = Arc::clone(&self.inner).try_lock_owned()?;
        let id = self.holders.next.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::clone(&self.holders).register(id, site, "lock", g))
    }
}

/// A `tokio::sync::RwLock<()>` that records its holders.
pub struct TracedRwLock {
    inner: Arc<RwLock<()>>,
    holders: Arc<Holders>,
}

impl TracedRwLock {
    #[must_use]
    pub fn new(kind: &'static str) -> Self {
        Self {
            inner: Arc::new(RwLock::new(())),
            holders: Holders::new(kind),
        }
    }

    pub fn set_label(&self, label: &str) {
        let _ = self.holders.label.set(Arc::from(label));
    }

    #[track_caller]
    pub fn read(&self) -> impl Future<Output = TrackedReadGuard<'_>> + Send + '_ {
        let site = Location::caller();
        Arc::clone(&self.holders).acquire(site, "read", self.inner.read())
    }

    #[track_caller]
    pub fn write(&self) -> impl Future<Output = TrackedWriteGuard<'_>> + Send + '_ {
        let site = Location::caller();
        Arc::clone(&self.holders).acquire(site, "write", self.inner.write())
    }

    #[track_caller]
    pub fn read_owned(
        self: Arc<Self>,
    ) -> impl Future<Output = TrackedOwnedReadGuard> + Send + 'static {
        let site = Location::caller();
        let holders = Arc::clone(&self.holders);
        holders.acquire(site, "read", Arc::clone(&self.inner).read_owned())
    }

    #[track_caller]
    pub fn write_owned(
        self: Arc<Self>,
    ) -> impl Future<Output = TrackedOwnedWriteGuard> + Send + 'static {
        let site = Location::caller();
        let holders = Arc::clone(&self.holders);
        holders.acquire(site, "write", Arc::clone(&self.inner).write_owned())
    }

    /// # Errors
    ///
    /// Returns the inner error when the lock is held.
    #[track_caller]
    pub fn try_read(&self) -> Result<TrackedReadGuard<'_>, TryLockError> {
        let site = Location::caller();
        let g = self.inner.try_read()?;
        let id = self.holders.next.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::clone(&self.holders).register(id, site, "read", g))
    }

    /// # Errors
    ///
    /// Returns the inner error when the lock is held.
    #[track_caller]
    pub fn try_read_owned(self: Arc<Self>) -> Result<TrackedOwnedReadGuard, TryLockError> {
        let site = Location::caller();
        let g = Arc::clone(&self.inner).try_read_owned()?;
        let id = self.holders.next.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::clone(&self.holders).register(id, site, "read", g))
    }

    /// # Errors
    ///
    /// Returns the inner error when the lock is held.
    #[track_caller]
    pub fn try_write(&self) -> Result<TrackedWriteGuard<'_>, TryLockError> {
        let site = Location::caller();
        let g = self.inner.try_write()?;
        let id = self.holders.next.fetch_add(1, Ordering::Relaxed);
        Ok(Arc::clone(&self.holders).register(id, site, "write", g))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_slow_wait_names_the_holder() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let fence = Arc::new(TracedRwLock::new("listing_fence"));
        fence.set_label("t (id)");
        let held = Arc::clone(&fence).write_owned().await;
        let waiter = tokio::spawn({
            let fence = Arc::clone(&fence);
            async move {
                let started = Instant::now();
                let _g = fence.read().await;
                started.elapsed()
            }
        });
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(fence.holders.held.lock().len(), 1);
        assert_eq!(fence.holders.waiting.lock().len(), 1);
        drop(held);
        let waited = waiter.await.expect("waiter finishes");
        assert!(waited >= Duration::from_millis(1_400), "waited {waited:?}");
        assert!(fence.holders.held.lock().is_empty());
        assert!(fence.holders.waiting.lock().is_empty());
        let fast = fence.try_write().expect("free after both release");
        assert_eq!(fence.holders.held.lock().len(), 1);
        drop(fast);
        assert!(fence.holders.held.lock().is_empty());
    }
}
