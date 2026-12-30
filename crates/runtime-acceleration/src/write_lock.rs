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

//! The write lock of one accelerated table.
//!
//! Refresh, change-stream (CDC) apply, the cache writer, retention and
//! acceleration snapshot creation each take it exclusively ([`AcceleratorWriteLock::lock`]):
//! a snapshot captures a row set that one point in time produced, and those
//! writers order their changes and the table's freshness marker against it.
//!
//! A direct user write (`INSERT`, `UPDATE`, `DELETE`) takes it shared
//! ([`AcceleratorWriteLock::shared_owned`]): it still waits for, and holds
//! off, every exclusive holder, but direct writes run alongside each other,
//! each ordered by the accelerator's own write path, as they did before
//! snapshots took the lock. An accelerator can then commit concurrent writes
//! together instead of one at a time.
//!
//! The commit of a checkpoint holds a second guard ([`AcceleratorWriteLock::begin_checkpoint`]).
//! A table that is replaced waits for that one alone, not for a direct write whose client
//! may never end it.

use std::sync::Arc;

use tokio::sync::{
    Mutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, RwLockWriteGuard,
    TryLockError,
};

#[derive(Debug, Default)]
pub struct AcceleratorWriteLock {
    writes: Arc<RwLock<()>>,
    /// Held while a checkpoint commits ([`Self::begin_checkpoint`]).
    checkpoint: Arc<Mutex<()>>,
}

impl AcceleratorWriteLock {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Take the lock exclusively.
    pub async fn lock(&self) -> RwLockWriteGuard<'_, ()> {
        self.writes.write().await
    }

    /// [`Self::lock`], as a guard that owns its share of the lock.
    pub async fn lock_owned(self: Arc<Self>) -> OwnedRwLockWriteGuard<()> {
        Arc::clone(&self.writes).write_owned().await
    }

    /// Take the lock exclusively if no one holds it.
    ///
    /// # Errors
    ///
    /// Returns an error when another holder has it.
    pub fn try_lock(&self) -> Result<RwLockWriteGuard<'_, ()>, TryLockError> {
        self.writes.try_write()
    }

    /// Take the lock shared with other direct writes.
    pub async fn shared_owned(self: Arc<Self>) -> OwnedRwLockReadGuard<()> {
        Arc::clone(&self.writes).read_owned().await
    }

    /// The guard a checkpoint holds until it has committed.
    pub async fn begin_checkpoint(&self) -> OwnedMutexGuard<()> {
        Arc::clone(&self.checkpoint).lock_owned().await
    }

    /// Wait until no checkpoint is committing.
    pub async fn checkpoint_ended(&self) {
        drop(self.checkpoint.lock().await);
    }
}
