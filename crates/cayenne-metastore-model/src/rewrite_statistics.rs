// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The table statistics a full compaction records, against the writes that
//! land while it runs and a stop at any point.
//!
//! The table starts with one live row, and a statistics record that also holds
//! the value of a row since replaced. Each write commits a file with one row of
//! a new value; the file is unsketched, and its statistics are queued in memory,
//! until a statistics record adds them and names the file. The compaction
//! captures the live rows, reads the files of the writes that landed since,
//! then commits under the listing fence, where no write lands. Its commit
//! replaces the statistics in the same record when it has read every write it
//! keeps. Otherwise the commit merges the captured rows onto the statistics,
//! and a second record replaces them once those files are read. It holds the
//! statistics lock from its commit to that second record, so no queued
//! statistics are recorded between them. Both kinds of record count the captured
//! rows, exactly when no write was kept, and drop the queued statistics of the
//! writes captured. A commit that records no statistics marks the compaction's
//! files unsketched when it removes an unsketched file.
//!
//! One write may be a checkpoint of the in-memory tier: it commits its file with
//! its statistics in one record, and publishes the file in memory afterwards.
//! The compaction's capture waits for that publish; its commit does not, and
//! counts the unpublished file as a write it keeps.
//!
//! The process drops the queued statistics a commit counted only once it has
//! published the snapshot in memory. A compaction cancelled before that leaves
//! them queued with its locks released. They may be recorded after it, which can
//! count a row twice, so the count they make is not exact. The table takes no
//! write until it is loaded again.
//!
//! A stop keeps the committed state and loses what is in memory. The next open
//! reads the unsketched files again and distrusts a count recorded without
//! them, so the committed state must be sound with only that repair.
//!
//! Modes: `one-record` is the design. `after-commit` always records the
//! statistics in a record after the commit; a stop between the two must find
//! the new snapshot with the replaced row's value. `ignores-late-writes`
//! replaces the statistics in the commit without checking for writes it did
//! not read; it must lose a live row's value. `keeps-captured-deltas` leaves
//! the queued statistics of captured writes in place; it must count a row
//! twice. `exact-after-cancel` keeps the count exact when it records queued
//! statistics after a cancelled compaction; it must count a row twice.
//! `published-only` keeps only the writes published in memory; it must lose the
//! value of a checkpoint's row.

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// How many writes land.
    bound: u8,
}

/// A set of rows, one bit each: bit 0 is the replaced row, bit 1 the first
/// live row, and bit `2 + i` the row of write `i`.
type Rows = u8;
const REPLACED: Rows = 1;
const FIRST: Rows = 2;

fn row_of(write: u8) -> Rows {
    1 << (2 + write)
}

fn count(rows: Rows) -> u8 {
    u8::try_from(rows.count_ones()).unwrap_or(u8::MAX)
}

/// How far the compaction is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Compaction {
    Idle,
    /// It encodes `input`, and has read the kept writes in `read`.
    Encoding {
        input: Rows,
        read: Rows,
    },
    /// Its commit landed, and is not published in memory. It read every write it
    /// keeps, or `kept` are still to be read.
    Committed {
        input: Rows,
        kept: Rows,
        recorded: bool,
        finished: bool,
    },
    /// Its snapshot is current, and its statistics are still to be recorded,
    /// with those of the writes in `kept` that landed before its commit.
    Unrecorded {
        input: Rows,
        kept: Rows,
    },
    Done,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "each is an independent fact of the protocol's state"
)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// Committed: the live rows.
    live: Rows,
    /// Committed: the writes whose file no statistics record names.
    unsketched: Rows,
    /// Committed: the rows the statistics hold the values of.
    held: Rows,
    /// Committed: the row count, and whether it claims to be exact.
    rows: u8,
    exact: bool,
    /// Committed: whether the compaction's snapshot is current, and whether it
    /// kept a write it had not read.
    compacted: bool,
    kept_unread: bool,
    /// In memory: the writes whose statistics are queued.
    queued: Rows,
    /// In memory: the row of a checkpoint that is committed and not published.
    unpublished: Rows,
    /// Whether the compaction committed with a checkpoint unpublished.
    over_unpublished: bool,
    /// In memory: the compaction was cancelled before it published its commit.
    cancelled: bool,
    writes: u8,
    compaction: Compaction,
    stopped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The next write commits its file and queues its statistics.
    Write,
    /// A checkpoint of the in-memory tier commits the next write with its
    /// statistics.
    Checkpoint,
    /// The checkpoint publishes its file in memory.
    PublishCheckpoint,
    /// The queued statistics are recorded.
    RecordQueued,
    /// The compaction captures the live rows.
    Capture,
    /// The compaction reads the writes that landed since. Cayenne does so for
    /// inline rows only; a write with files stays unread until after the commit.
    ReadKept,
    /// The compaction commits its snapshot.
    Commit,
    /// The compaction publishes its commit in memory, and drops the queued
    /// statistics it counted.
    PublishCommit,
    /// The compaction is cancelled between its commit and that publish.
    Cancel,
    /// The statistics replace those the commit merged.
    RecordAfterCommit,
    /// The process stops.
    Stop,
}

impl Protocol {
    #[must_use]
    pub fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound: u8::try_from(bound).unwrap_or(u8::MAX),
        }
    }

    fn mode(&self, name: &str) -> bool {
        self.mode == name
    }

    /// The writes a compaction of `input` finds it keeps.
    fn kept(&self, state: &State, input: Rows) -> Rows {
        let kept = state.live & !input;
        if self.mode("published-only") {
            kept & !state.unpublished
        } else {
            kept
        }
    }

    /// Replace the statistics with those of `input` and the kept writes `read`.
    fn replace_statistics(state: &mut State, input: Rows, read: Rows) {
        state.held = input | read;
        state.rows = count(input);
        state.exact = read == 0;
        state.unsketched &= !(input | read);
    }
}

const VALUES: &str = "statistics hold every live row's value or leave its file unsketched";
const COUNT: &str = "an exact count with every file sketched is the live row count";
const REPLACED_VALUE: &str =
    "a compaction that read every write it kept leaves no replaced row's value";

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            live: FIRST,
            unsketched: 0,
            held: FIRST | REPLACED,
            rows: 1,
            exact: true,
            compacted: false,
            kept_unread: false,
            queued: 0,
            unpublished: 0,
            over_unpublished: false,
            cancelled: false,
            writes: 0,
            compaction: Compaction::Idle,
            stopped: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.stopped {
            return;
        }
        actions.push(Action::Stop);
        // The listing fence is held from the commit to its publish, and the
        // statistics lock until the last statistics are recorded.
        let fence_held = matches!(state.compaction, Compaction::Committed { .. });
        let lock_held = fence_held || matches!(state.compaction, Compaction::Unrecorded { .. });
        let writable = state.writes < self.bound && !state.cancelled;
        if writable && !fence_held {
            actions.push(Action::Write);
        }
        if writable && state.unpublished == 0 && !lock_held {
            actions.push(Action::Checkpoint);
        }
        if state.unpublished != 0 && !fence_held {
            actions.push(Action::PublishCheckpoint);
        }
        if state.queued != 0 && !lock_held {
            actions.push(Action::RecordQueued);
        }
        match state.compaction {
            Compaction::Idle if state.unpublished != 0 => {}
            Compaction::Idle => actions.push(Action::Capture),
            Compaction::Encoding { input, read } => {
                if self.kept(state, input) != read {
                    actions.push(Action::ReadKept);
                }
                actions.push(Action::Commit);
            }
            Compaction::Committed { .. } => {
                actions.push(Action::PublishCommit);
                actions.push(Action::Cancel);
            }
            Compaction::Unrecorded { .. } => actions.push(Action::RecordAfterCommit),
            Compaction::Done => {}
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Write => {
                let row = row_of(state.writes);
                state.writes += 1;
                state.live |= row;
                state.unsketched |= row;
                state.queued |= row;
            }
            Action::Checkpoint => {
                let row = row_of(state.writes);
                state.writes += 1;
                state.live |= row;
                state.held |= row;
                state.rows += 1;
                state.unpublished = row;
            }
            Action::PublishCheckpoint => state.unpublished = 0,
            Action::RecordQueued => {
                state.held |= state.queued;
                state.rows += count(state.queued);
                state.exact &= !state.cancelled || self.mode("exact-after-cancel");
                state.unsketched &= !state.queued;
                state.queued = 0;
            }
            Action::Capture => {
                state.compaction = Compaction::Encoding {
                    input: state.live,
                    read: 0,
                };
            }
            Action::ReadKept => {
                let Compaction::Encoding { input, .. } = state.compaction else {
                    return None;
                };
                state.compaction = Compaction::Encoding {
                    input,
                    read: self.kept(&state, input),
                };
            }
            Action::Commit => {
                let Compaction::Encoding { input, read } = state.compaction else {
                    return None;
                };
                let kept = self.kept(&state, input);
                state.compacted = true;
                state.kept_unread = kept != read;
                state.over_unpublished = state.unpublished != 0;
                // A commit that removes an unsketched file marks its own files
                // unsketched, unless its statistics name them.
                if state.unsketched & input != 0 {
                    state.unsketched |= input;
                }
                let finished = self.mode("ignores-late-writes")
                    || (!state.kept_unread && !self.mode("after-commit"));
                let recorded = finished || !self.mode("after-commit");
                if finished {
                    Self::replace_statistics(&mut state, input, read);
                } else if recorded {
                    state.held |= input;
                    state.rows = count(input);
                    state.exact = false;
                    state.unsketched &= !input;
                }
                state.compaction = Compaction::Committed {
                    input,
                    kept,
                    recorded,
                    finished,
                };
            }
            Action::PublishCommit => {
                let Compaction::Committed {
                    input,
                    kept,
                    recorded,
                    finished,
                } = state.compaction
                else {
                    return None;
                };
                if recorded && !self.mode("keeps-captured-deltas") {
                    state.queued &= !input;
                }
                state.compaction = if finished {
                    Compaction::Done
                } else {
                    Compaction::Unrecorded { input, kept }
                };
            }
            Action::Cancel => {
                state.cancelled = true;
                state.compaction = Compaction::Done;
            }
            Action::RecordAfterCommit => {
                let Compaction::Unrecorded { input, kept } = state.compaction else {
                    return None;
                };
                Self::replace_statistics(&mut state, input, kept);
                if !self.mode("keeps-captured-deltas") {
                    state.queued &= !input;
                }
                state.compaction = Compaction::Done;
            }
            Action::Stop => {
                state.stopped = true;
                state.queued = 0;
                state.unpublished = 0;
                state.compaction = Compaction::Done;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(VALUES, |_, s: &State| {
                s.live & !(s.held | s.unsketched) == 0
            }),
            Property::always(COUNT, |_, s: &State| {
                !s.exact || s.unsketched != 0 || s.rows == count(s.live)
            }),
            Property::always(REPLACED_VALUE, |_, s: &State| {
                !s.compacted || s.kept_unread || s.held & REPLACED == 0
            }),
            Property::sometimes(
                "a commit records the values of a kept write",
                |_, s: &State| s.compacted && !s.kept_unread && !s.exact,
            ),
            Property::sometimes(
                "a stop finds an exact count after a commit",
                |_, s: &State| s.stopped && s.compacted && s.exact && s.unsketched == 0,
            ),
            Property::sometimes(
                "a compaction commits before a checkpoint publishes",
                |_, s: &State| s.over_unpublished,
            ),
            Property::sometimes(
                "a cancelled compaction leaves counted statistics queued",
                |_, s: &State| s.cancelled && s.exact && s.queued != 0,
            ),
            Property::sometimes("a write lands too late to be read", |_, s: &State| {
                s.stopped && s.kept_unread
            }),
        ]
    }
}
