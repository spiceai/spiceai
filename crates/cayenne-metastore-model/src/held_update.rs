// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! An UPDATE of a dataset without an upsert key, on the instance that writes
//! it. The UPDATE removes the rows it matches and adds their new versions; the
//! table holds row `a`, and the UPDATE turns it into `b`.
//!
//! The UPDATE holds both changes back and hands them to the log as one record
//! (a conditional publication of the head); queries of the table on this
//! instance answer what it has published. While it runs it takes in-memory
//! holds (rows hidden from its own reads, entries awaiting publication), and
//! each hold releases when it is dropped. The UPDATE can be cancelled at any
//! point before the log's answer, and the answer can be lost: the request then
//! lands, or stays in flight and lands or is dropped later. A cancelled or
//! unanswered UPDATE leaves the table's in-memory state possibly different
//! from the head, so it marks the table's outcome unknown: queries are refused
//! until the table reloads from the head. The mark is skipped only when the
//! UPDATE never handed its record to the log and every hold it took has been
//! released, because then nothing it did is visible anywhere. (A reload waits
//! for a copy still in flight; the `unknown-outcome` runs model the fence that
//! makes a late copy fail its condition.)
//!
//! Modes: `held` is the design. `two-commits` commits the removal and the
//! addition as two records, as a keyless UPDATE did before; it must tear the
//! head. `no-mark-after-hand-over` skips the mark whenever every hold was
//! released, even after the record reached the log; `no-mark-for-holds` skips
//! it whenever the record never reached the log, even with a hold that was not
//! released (a hold the cancellation leaked). Each must serve a query an
//! answer the head does not hold.

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
}

/// A record of the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Record {
    /// Removes `a`.
    Remove,
    /// Adds `b`.
    Add,
    /// Removes `a` and adds `b`.
    Update,
}

/// Where the UPDATE is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Stage {
    /// Not started.
    Idle,
    /// Its data is uploaded and its holds are taken; nothing reached the log.
    Staged,
    /// `two-commits` only: the removal committed, the addition not yet.
    Removed,
    /// Its record was handed to the log; the answer has not come back.
    HandedOver,
    /// Finished: applied, refused or cancelled.
    Done,
}

/// The rows: whether `a` and `b` are present.
pub type Rows = (bool, bool);
const BEFORE: Rows = (true, false);
const AFTER: Rows = (false, true);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub struct State {
    /// The committed records, in commit order.
    log: Vec<Record>,
    stage: Stage,
    /// The UPDATE's record reached the log (it was handed over).
    reached_log: bool,
    /// A hold is taken and not released: queries outside the UPDATE are not
    /// served from it, but once the UPDATE ends it hides `a`.
    hold: bool,
    /// The UPDATE's request is still on its way to the store.
    in_flight: bool,
    /// What the table published to queries on this instance.
    published: Rows,
    /// The outcome is marked unknown: queries are refused until a reload.
    marked: bool,
    /// Witnesses.
    cancelled_without_reload: bool,
    reloaded: bool,
    applied: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The UPDATE uploads its data and takes its holds.
    Stage,
    /// `two-commits`: the removal's own record commits.
    CommitRemoval,
    /// The UPDATE hands its record (in `two-commits`, the addition's) to the
    /// log.
    HandOver,
    /// The log accepts the record and answers; the UPDATE publishes.
    Accept,
    /// The record lands and the answer is lost.
    LostLanded,
    /// The answer is lost before the record lands; a copy is in flight.
    LostInFlight,
    /// The in-flight copy lands.
    Deliver,
    /// The in-flight copy is dropped (or fenced).
    Drop,
    /// The UPDATE is cancelled; its holds release.
    Cancel,
    /// The UPDATE is cancelled and a hold leaks: it is never released.
    CancelLeakingHold,
    /// The table reloads from the head.
    Reload,
}

impl Protocol {
    #[must_use]
    pub fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn mode(&self, name: &str) -> bool {
        self.mode == name
    }
    fn two_commits(&self) -> bool {
        self.mode("two-commits")
    }
    /// The UPDATE ended without a known outcome: mark it unless the mode's
    /// rule says nothing it did is visible.
    fn end_unknown(&self, state: &mut State) {
        state.stage = Stage::Done;
        let skip = if self.mode("no-mark-after-hand-over") {
            !state.hold
        } else if self.mode("no-mark-for-holds") {
            !state.reached_log
        } else {
            !state.reached_log && !state.hold
        };
        if skip {
            state.cancelled_without_reload = true;
        } else {
            state.marked = true;
        }
    }
}

/// The rows the head holds.
fn head(log: &[Record]) -> Rows {
    log.iter().fold(BEFORE, |(a, b), record| match record {
        Record::Remove => (false, b),
        Record::Add => (a, true),
        Record::Update => AFTER,
    })
}

/// What a query of the table on this instance answers outside the UPDATE:
/// `None` while it is refused.
fn served(state: &State) -> Option<Rows> {
    if state.marked {
        return None;
    }
    let (a, b) = state.published;
    // A hold still taken once the UPDATE ended hides `a`.
    let leaked = state.hold && state.stage == Stage::Done;
    Some((a && !leaked, b))
}

const NEVER_TORN: &str = "the head holds the rows before or after the UPDATE";
const SERVES_THE_HEAD: &str = "a query served after the UPDATE answers the head";

fn never_torn(state: &State) -> bool {
    let rows = head(&state.log);
    rows == BEFORE || rows == AFTER
}

fn serves_the_head(state: &State) -> bool {
    // A query is checked once the UPDATE has ended and nothing is in flight;
    // while it runs, queries answer what was published, which the head still
    // holds until the record lands.
    if state.stage != Stage::Done || state.in_flight {
        return true;
    }
    served(state).is_none_or(|rows| rows == head(&state.log))
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            stage: Stage::Idle,
            reached_log: false,
            hold: false,
            in_flight: false,
            published: BEFORE,
            marked: false,
            cancelled_without_reload: false,
            reloaded: false,
            applied: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        match state.stage {
            Stage::Idle => actions.push(Action::Stage),
            Stage::Staged => {
                actions.push(if self.two_commits() {
                    Action::CommitRemoval
                } else {
                    Action::HandOver
                });
                actions.extend([Action::Cancel, Action::CancelLeakingHold]);
            }
            Stage::Removed => {
                actions.extend([Action::HandOver, Action::Cancel, Action::CancelLeakingHold]);
            }
            Stage::HandedOver => {
                actions.extend([
                    Action::Accept,
                    Action::LostLanded,
                    Action::LostInFlight,
                    Action::Cancel,
                    Action::CancelLeakingHold,
                ]);
            }
            Stage::Done => {}
        }
        if state.in_flight {
            actions.extend([Action::Deliver, Action::Drop]);
        }
        if state.marked && !state.in_flight {
            actions.push(Action::Reload);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        let record = if self.two_commits() {
            Record::Add
        } else {
            Record::Update
        };
        match action {
            Action::Stage => {
                state.stage = Stage::Staged;
                state.hold = true;
            }
            Action::CommitRemoval => {
                // Its own record, acknowledged; the removal is published.
                state.log.push(Record::Remove);
                state.published = head(&state.log);
                state.stage = Stage::Removed;
            }
            Action::HandOver => {
                state.reached_log = true;
                state.stage = Stage::HandedOver;
            }
            Action::Accept => {
                state.log.push(record);
                state.published = head(&state.log);
                state.hold = false;
                state.stage = Stage::Done;
                state.applied = true;
            }
            Action::LostLanded => {
                state.log.push(record);
                state.hold = false;
                self.end_unknown(&mut state);
            }
            Action::LostInFlight => {
                state.in_flight = true;
                state.hold = false;
                self.end_unknown(&mut state);
            }
            Action::Cancel | Action::CancelLeakingHold => {
                // A cancellation after the hand-over may leave the request in
                // flight; it lands or is dropped later.
                if state.stage == Stage::HandedOver {
                    state.in_flight = true;
                }
                state.hold = action == Action::CancelLeakingHold;
                self.end_unknown(&mut state);
            }
            Action::Deliver => {
                state.in_flight = false;
                state.log.push(record);
            }
            Action::Drop => {
                state.in_flight = false;
            }
            Action::Reload => {
                state.published = head(&state.log);
                state.hold = false;
                state.marked = false;
                state.reloaded = true;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(NEVER_TORN, |_, s: &State| never_torn(s)),
            Property::always(SERVES_THE_HEAD, |_, s: &State| serves_the_head(s)),
            Property::sometimes("the UPDATE applies", |_, s: &State| s.applied),
            Property::sometimes(
                "a cancelled UPDATE that reached nothing ends without a reload",
                |_, s: &State| {
                    s.cancelled_without_reload && s.stage == Stage::Done && s.log.is_empty()
                },
            ),
            Property::sometimes("an unknown outcome reloads the head", |_, s: &State| {
                s.reloaded && !s.marked
            }),
        ]
    }
}
