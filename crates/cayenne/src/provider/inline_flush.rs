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

//! The inline flush: moving the rows held inline in the metastore into a
//! Vortex data file.

use std::sync::Arc;

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, watch};

/// A gate every inline flush passes through while it encodes its data file,
/// so a test can hold a flush in that step and observe what readers and
/// writers can do meanwhile ([`super::table::CayenneTableProvider::hold_inline_flush_encode`]).
///
/// Uncontended outside such a test: a flush takes the read side, and nothing
/// but a test takes the write side.
#[derive(Debug)]
pub(crate) struct InlineFlushEncodeGate {
    gate: Arc<RwLock<()>>,
    /// How many flushes have entered their encode step.
    entered: watch::Sender<u64>,
}

impl Default for InlineFlushEncodeGate {
    fn default() -> Self {
        Self {
            gate: Arc::new(RwLock::new(())),
            entered: watch::Sender::new(0),
        }
    }
}

impl InlineFlushEncodeGate {
    /// Record that a flush has entered its encode step, then wait while a
    /// test holds the gate. The returned guard spans the encode.
    pub(crate) async fn enter(&self) -> OwnedRwLockReadGuard<()> {
        self.entered.send_modify(|entered| *entered += 1);
        Arc::clone(&self.gate).read_owned().await
    }

    /// Hold every flush that reaches its encode step there until the returned
    /// hold drops.
    pub(crate) async fn hold(&self) -> InlineFlushEncodeHold {
        let mut entered = self.entered.subscribe();
        let start = *entered.borrow_and_update();
        InlineFlushEncodeHold {
            _guard: Arc::clone(&self.gate).write_owned().await,
            entered,
            start,
        }
    }
}

/// Holds inline flushes in their encode step until dropped; see
/// [`super::table::CayenneTableProvider::hold_inline_flush_encode`].
#[derive(Debug)]
pub struct InlineFlushEncodeHold {
    _guard: OwnedRwLockWriteGuard<()>,
    entered: watch::Receiver<u64>,
    start: u64,
}

impl InlineFlushEncodeHold {
    /// Wait until a flush has entered its encode step since the hold was taken.
    ///
    /// # Errors
    ///
    /// Returns an error when the table was dropped first.
    pub async fn wait_until_encoding(&mut self) -> Result<(), watch::error::RecvError> {
        let start = self.start;
        self.entered.wait_for(|entered| *entered > start).await?;
        Ok(())
    }
}
