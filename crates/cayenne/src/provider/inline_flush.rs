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
//! Vortex data file. The flush itself is
//! [`super::table::CayenneTableProvider::checkpoint_inlined_data`]; this module
//! holds the gates a test uses to stop a flush at one of its steps, and the
//! texts of the warnings a flush logs.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, watch};

/// The warning for a flush whose commit reported an error although it
/// committed: its rows are in the data file and no longer buffered.
pub(crate) fn flush_committed_despite_error_warning(
    dataset: &str,
    error: &impl std::fmt::Display,
) -> String {
    format!(
        "Dataset '{dataset}': moving recently written rows into a data file reported an error, but the move completed, so every row is stored exactly once and no action is needed. If this message repeats, check the free space and health of the volume that holds the dataset's acceleration. Cause: {error}"
    )
}

/// The warning for an automatic checkpoint pass that failed: the rows it was
/// moving stay buffered, and the next write starts another pass.
pub(crate) fn checkpoint_failed_warning(dataset: &str, error: &impl std::fmt::Display) -> String {
    format!(
        "Dataset '{dataset}': failed to move recently written rows into data files, so they stay in the dataset's write buffer, where queries still read them; Spice retries on the next write. If this message repeats, check the free space and health of the volume that holds the dataset's acceleration. See: https://spiceai.org/docs/components/data-accelerators Cause: {error}"
    )
}

/// A step of an inline flush, or of the automatic checkpoint pass that runs
/// it, a test can hold it in
/// ([`super::table::CayenneTableProvider::hold_inline_flush_at`]).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InlineFlushStep {
    /// While it encodes its file.
    Encode,
    /// With its file staged, and a staged file's WAL written, before the
    /// metastore commit that publishes it.
    Commit,
    /// After that commit, before its files are visible and the inline state
    /// flips.
    Publish,
    /// After an automatic checkpoint pass has finished, whether or not it
    /// flushed, before it frees its slot for the next pass.
    PassEnd,
}

impl InlineFlushStep {
    const ALL: [Self; 4] = [Self::Encode, Self::Commit, Self::Publish, Self::PassEnd];

    fn index(self) -> usize {
        match self {
            Self::Encode => 0,
            Self::Commit => 1,
            Self::Publish => 2,
            Self::PassEnd => 3,
        }
    }
}

/// One step's gate: a flush takes the read side as it passes, and only a test
/// takes the write side, so it is uncontended outside such a test.
#[derive(Debug)]
struct StepGate {
    gate: Arc<RwLock<()>>,
    /// How many flushes have reached the step.
    entered: watch::Sender<u64>,
}

impl Default for StepGate {
    fn default() -> Self {
        Self {
            gate: Arc::new(RwLock::new(())),
            entered: watch::Sender::new(0),
        }
    }
}

/// The gates of every [`InlineFlushStep`], and how many flushes discarded
/// their file because their input changed while they encoded.
#[derive(Debug, Default)]
pub(crate) struct InlineFlushGates {
    steps: [StepGate; InlineFlushStep::ALL.len()],
    restarts: AtomicU64,
}

impl InlineFlushGates {
    /// Record that a flush has reached `step`, then wait while a test holds
    /// it there. The returned guard spans the step.
    pub(crate) async fn enter(&self, step: InlineFlushStep) -> OwnedRwLockReadGuard<()> {
        let gate = &self.steps[step.index()];
        gate.entered.send_modify(|entered| *entered += 1);
        Arc::clone(&gate.gate).read_owned().await
    }

    /// Hold every flush that reaches `step` there until the returned hold
    /// drops.
    pub(crate) async fn hold(&self, step: InlineFlushStep) -> InlineFlushHold {
        let gate = &self.steps[step.index()];
        let mut entered = gate.entered.subscribe();
        let start = *entered.borrow_and_update();
        InlineFlushHold {
            _guard: Arc::clone(&gate.gate).write_owned().await,
            entered,
            start,
        }
    }

    /// Count a flush that discarded its file and ran again.
    pub(crate) fn record_restart(&self) {
        self.restarts.fetch_add(1, Ordering::Relaxed);
    }

    /// How many flushes discarded their file and ran again.
    pub(crate) fn restarts(&self) -> u64 {
        self.restarts.load(Ordering::Relaxed)
    }
}

/// Holds inline flushes at one step until dropped; see
/// [`super::table::CayenneTableProvider::hold_inline_flush_at`].
#[doc(hidden)]
#[derive(Debug)]
pub struct InlineFlushHold {
    _guard: OwnedRwLockWriteGuard<()>,
    entered: watch::Receiver<u64>,
    start: u64,
}

impl InlineFlushHold {
    /// Wait until a flush has reached the held step since the hold was taken.
    ///
    /// # Errors
    ///
    /// Returns an error when the table was dropped first.
    pub async fn wait_until_reached(&mut self) -> Result<(), watch::error::RecvError> {
        let start = self.start;
        self.entered.wait_for(|entered| *entered > start).await?;
        Ok(())
    }

    /// Wait until a flush has reached its encode step since the hold was taken.
    ///
    /// # Errors
    ///
    /// Returns an error when the table was dropped first.
    pub async fn wait_until_encoding(&mut self) -> Result<(), watch::error::RecvError> {
        self.wait_until_reached().await
    }
}

#[cfg(test)]
mod tests {
    use super::{checkpoint_failed_warning, flush_committed_despite_error_warning};

    #[test]
    fn the_committed_despite_error_warning_names_the_dataset_and_says_no_action_is_needed() {
        assert_eq!(
            flush_committed_despite_error_warning("otel_logs", &"disk I/O error"),
            "Dataset 'otel_logs': moving recently written rows into a data file reported an error, but the move completed, so every row is stored exactly once and no action is needed. If this message repeats, check the free space and health of the volume that holds the dataset's acceleration. Cause: disk I/O error"
        );
    }

    #[test]
    fn the_checkpoint_failed_warning_names_the_dataset_its_impact_and_the_docs() {
        assert_eq!(
            checkpoint_failed_warning("otel_logs", &"database or disk is full"),
            "Dataset 'otel_logs': failed to move recently written rows into data files, so they stay in the dataset's write buffer, where queries still read them; Spice retries on the next write. If this message repeats, check the free space and health of the volume that holds the dataset's acceleration. See: https://spiceai.org/docs/components/data-accelerators Cause: database or disk is full"
        );
    }
}
