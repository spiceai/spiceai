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

//! When a table's follow-up sweep of its retired files runs.
//!
//! At most one follow-up runs per table, so a high retirement rate cannot
//! multiply them. Callers ask for a sweep at different times: a directory
//! retired just now after the cleanup grace, a retired file after the rest of
//! its retention, an orphan after a whole retention. The follow-up sweeps at
//! the earliest time asked for, so a caller that needs a sweep soon is never
//! held to a later time another caller asked for first.

use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

/// The deadline of a table's follow-up sweep, shared by every instance handle
/// of the table.
#[derive(Debug, Default)]
pub(crate) struct SweepFollowUp {
    state: Mutex<State>,
    /// Wakes the waiting follow-up when its sweep moves earlier.
    sooner: Notify,
}

#[derive(Debug, Default)]
struct State {
    /// Whether a follow-up task runs.
    running: bool,
    /// When the follow-up sweeps next. `None` while it sweeps and no caller
    /// has asked for another sweep since.
    due: Option<Instant>,
}

/// The time `wait` from now. A wait too long for the clock is 30 years, as
/// for [`tokio::time::sleep`].
pub(crate) fn after(wait: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(wait)
        .unwrap_or_else(|| now + Duration::from_hours(30 * 365 * 24))
}

impl SweepFollowUp {
    /// Asks for a sweep at `at`. Returns `true` when no follow-up runs, so the
    /// caller must start one, which sweeps at `at`. Otherwise the running
    /// follow-up sweeps at `at` when that is earlier than it would have.
    pub(crate) fn schedule(&self, at: Instant) -> bool {
        let mut state = self.state.lock();
        if !state.running {
            state.running = true;
            state.due = Some(at);
            return true;
        }
        if state.due.is_none_or(|due| at < due) {
            state.due = Some(at);
            self.sooner.notify_waiters();
        }
        false
    }

    /// Moves the follow-up's next sweep to `at` when that is earlier. Starts no
    /// follow-up.
    pub(crate) fn hasten(&self, at: Instant) {
        let mut state = self.state.lock();
        if state.due.is_some_and(|due| at < due) {
            state.due = Some(at);
            self.sooner.notify_waiters();
        }
    }

    /// Waits until the follow-up's next sweep is due, following every move
    /// earlier, and marks it sweeping. Returns at once when no sweep is due.
    pub(crate) async fn wait_until_due(&self) {
        loop {
            // Created before the deadline is read, so a move made after the
            // read still wakes this wait.
            let sooner = self.sooner.notified();
            let Some(due) = self.state.lock().due else {
                return;
            };
            tokio::select! {
                () = tokio::time::sleep_until(due) => break,
                () = sooner => {}
            }
        }
        self.state.lock().due = None;
    }

    /// Schedules the follow-up's next sweep at `at`, or earlier if a caller
    /// asked for an earlier one while it swept.
    pub(crate) fn rearm(&self, at: Instant) {
        let mut state = self.state.lock();
        state.due = Some(state.due.map_or(at, |due| due.min(at)));
    }

    /// When the follow-up sweeps next. `None` when none runs, or while it sweeps
    /// and no caller has asked for another sweep since.
    #[cfg(test)]
    pub(crate) fn due(&self) -> Option<Instant> {
        self.state.lock().due
    }

    /// Ends the running follow-up. Returns the time of a sweep a caller asked
    /// for since the follow-up last waited, which a new follow-up must serve.
    pub(crate) fn finish(&self) -> Option<Instant> {
        let mut state = self.state.lock();
        state.running = false;
        state.due.take()
    }
}
