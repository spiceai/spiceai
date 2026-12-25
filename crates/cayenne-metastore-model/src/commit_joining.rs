// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A compaction leaves its record for a write's commit to carry.
//!
//! One table's log commits one record at a time, carrying every change buffered
//! when it begins. Each write buffers one change and acknowledges once what it
//! waits for has committed. A compaction buffers its record and lets it join a
//! commit a write begins until its time runs out, then begins one itself. The
//! compaction may be cancelled at any point after it buffered the record, which
//! leaves the record in the buffer.
//!
//! - A write waits for the changes due when it asks, except a joining record: one
//!   whose time has not run out, or that a commit in flight carries. It always
//!   waits for its own change, and learns of its failure even when that came
//!   before it asked.
//! - A commit that fails also fails every change buffered after the ones it
//!   carries, which were applied on top of them.
//!
//! The properties: a write is acknowledged only once its change and every change
//! it was applied on top of have committed; and no change commits without the
//! changes it was applied on top of.
//!
//! Modes: `ordered` is the design. `marks-scope` lets a compaction run inside the
//! first write's scope mark the write's change as joining with its own record, and the
//! write then acknowledges outside the scope, so that change is not known as its
//! own; it must find a write acknowledged before its change commits.
//! `keeps-dependents` has a failed commit leave the changes buffered on top of it;
//! it must find one of them committed without what it was applied on.
use stateright::{Model, Property};

const DURABLE: &str = "an acknowledged write and all it was applied on have committed";
const PREFIX: &str = "no change commits without what it was applied on";

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    /// How many writes run.
    writes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Stage {
    Buffered,
    Flying,
    Committed,
    Failed,
}

/// A buffered change. Changes stand in the order they were applied.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Change {
    /// The write that made it, or `None` for the compaction's record.
    write: Option<usize>,
    stage: Stage,
    /// Whether it may join a commit another change begins.
    joining: bool,
    /// The changes it was applied on top of: those before it that had not failed.
    on: Vec<usize>,
}

/// What a write waits for, as positions among the changes, once it asked.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Waiter {
    NotAsked,
    Waiting(Vec<usize>),
    Acknowledged,
    Refused,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent finite-state protocol witnesses"
)]
pub(crate) struct State {
    changes: Vec<Change>,
    writes: Vec<Waiter>,
    /// Whether the record's time to join has run out.
    time_ran_out: bool,
    cancelled: bool,
    failed: bool,
    // Witnesses.
    carried_by_a_write: bool,
    committed_alone: bool,
    asked_past_the_record: bool,
    cancelled_record_committed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// The next write buffers its change.
    Write,
    /// The compaction buffers its record.
    Compact,
    TimeRunsOut,
    Cancel,
    /// A write asks for what it waits for.
    Ask(usize),
    /// A write waiting for a buffered change begins a commit.
    BeginForWrite(usize),
    /// The compaction begins a commit, its time having run out.
    BeginForRecord,
    Accept,
    Fail,
    /// A write waits for nothing more.
    Answer(usize),
}

impl Protocol {
    pub(crate) fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            writes: bound,
        }
    }

    fn mode(&self, name: &str) -> bool {
        self.mode == name
    }

    /// The changes write `write` waits for when it asks now.
    fn due(state: &State, write: usize) -> Vec<usize> {
        state
            .changes
            .iter()
            .enumerate()
            .filter(|(_, change)| {
                let open = matches!(change.stage, Stage::Buffered | Stage::Flying);
                let left_to_its_scope =
                    change.joining && (!state.time_ran_out || change.stage == Stage::Flying);
                let own = change.write == Some(write) && !change.joining;
                own || (open && !left_to_its_scope)
            })
            .map(|(at, _)| at)
            .collect()
    }

    fn flying(state: &State) -> bool {
        state.changes.iter().any(|c| c.stage == Stage::Flying)
    }

    fn record(state: &State) -> Option<&Change> {
        state.changes.iter().find(|c| c.write.is_none())
    }
}

/// Buffers a change on top of every change that has not failed.
fn buffer(state: &mut State, write: Option<usize>) {
    let on = (0..state.changes.len())
        .filter(|at| state.changes[*at].stage != Stage::Failed)
        .collect();
    state.changes.push(Change {
        write,
        stage: Stage::Buffered,
        joining: write.is_none(),
        on,
    });
}

fn begin(state: &mut State) {
    for change in &mut state.changes {
        if change.stage == Stage::Buffered {
            change.stage = Stage::Flying;
        }
    }
}

/// Whether every change `change` was applied on top of has committed.
fn on_committed(state: &State, change: &Change) -> bool {
    change
        .on
        .iter()
        .all(|at| state.changes[*at].stage == Stage::Committed)
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            changes: vec![],
            writes: vec![],
            time_ran_out: false,
            cancelled: false,
            failed: false,
            carried_by_a_write: false,
            committed_alone: false,
            asked_past_the_record: false,
            cancelled_record_committed: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.writes.len() < self.writes {
            actions.push(Action::Write);
        }
        let flying = Self::flying(state);
        match Self::record(state) {
            None => actions.push(Action::Compact),
            Some(record) => {
                let open = matches!(record.stage, Stage::Buffered | Stage::Flying);
                if open && !state.time_ran_out {
                    actions.push(Action::TimeRunsOut);
                }
                if open && !state.cancelled {
                    actions.push(Action::Cancel);
                }
                if record.stage == Stage::Buffered
                    && state.time_ran_out
                    && !state.cancelled
                    && !flying
                {
                    actions.push(Action::BeginForRecord);
                }
            }
        }
        if flying {
            actions.push(Action::Accept);
            if !state.failed {
                actions.push(Action::Fail);
            }
        }
        for (write, waiter) in state.writes.iter().enumerate() {
            match waiter {
                Waiter::NotAsked => actions.push(Action::Ask(write)),
                Waiter::Waiting(due) => {
                    let stage_of = |at: &usize| state.changes[*at].stage;
                    if !flying && due.iter().any(|at| stage_of(at) == Stage::Buffered) {
                        actions.push(Action::BeginForWrite(write));
                    }
                    if due
                        .iter()
                        .all(|at| matches!(stage_of(at), Stage::Committed | Stage::Failed))
                    {
                        actions.push(Action::Answer(write));
                    }
                }
                Waiter::Acknowledged | Waiter::Refused => {}
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Write => {
                let write = state.writes.len();
                buffer(&mut state, Some(write));
                state.writes.push(Waiter::NotAsked);
            }
            Action::Compact => {
                if self.mode("marks-scope") {
                    for change in &mut state.changes {
                        change.joining |=
                            change.write == Some(0) && change.stage == Stage::Buffered;
                    }
                }
                buffer(&mut state, None);
            }
            Action::TimeRunsOut => state.time_ran_out = true,
            Action::Cancel => state.cancelled = true,
            Action::Ask(write) => {
                let due = Self::due(last, write);
                // Its change has committed, and it waits for no buffered change,
                // though the record is one and may still join.
                state.asked_past_the_record |= last
                    .changes
                    .iter()
                    .any(|c| c.write == Some(write) && c.stage == Stage::Committed)
                    && Self::record(last).is_some_and(|c| c.stage == Stage::Buffered)
                    && due
                        .iter()
                        .all(|at| last.changes[*at].stage != Stage::Buffered);
                state.writes[write] = Waiter::Waiting(due);
            }
            Action::BeginForWrite(write) => {
                let buffered = |by: Option<usize>| {
                    last.changes
                        .iter()
                        .any(|c| c.write == by && c.stage == Stage::Buffered)
                };
                state.carried_by_a_write |= buffered(None) && buffered(Some(write));
                begin(&mut state);
            }
            Action::BeginForRecord => {
                state.committed_alone |= last
                    .changes
                    .iter()
                    .all(|c| c.write.is_none() || c.stage != Stage::Buffered);
                begin(&mut state);
            }
            Action::Accept => {
                for change in &mut state.changes {
                    if change.stage == Stage::Flying {
                        change.stage = Stage::Committed;
                        state.cancelled_record_committed |=
                            change.write.is_none() && state.cancelled;
                    }
                }
            }
            Action::Fail => {
                state.failed = true;
                for change in &mut state.changes {
                    if change.stage == Stage::Flying
                        || (change.stage == Stage::Buffered && !self.mode("keeps-dependents"))
                    {
                        change.stage = Stage::Failed;
                    }
                }
            }
            Action::Answer(write) => {
                let Waiter::Waiting(due) = &last.writes[write] else {
                    return None;
                };
                let refused = due
                    .iter()
                    .any(|at| last.changes[*at].stage == Stage::Failed);
                state.writes[write] = if refused {
                    Waiter::Refused
                } else {
                    Waiter::Acknowledged
                };
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(DURABLE, |_: &Self, s: &State| {
                s.changes.iter().all(|change| {
                    change
                        .write
                        .is_none_or(|write| s.writes[write] != Waiter::Acknowledged)
                        || (change.stage == Stage::Committed && on_committed(s, change))
                })
            }),
            Property::always(PREFIX, |_: &Self, s: &State| {
                s.changes
                    .iter()
                    .all(|change| change.stage != Stage::Committed || on_committed(s, change))
            }),
            Property::sometimes("a write's commit carries the record", |_, s: &State| {
                s.carried_by_a_write
            }),
            Property::sometimes("the record commits alone", |_, s: &State| s.committed_alone),
            Property::sometimes("a cancelled pass's record commits", |_, s: &State| {
                s.cancelled_record_committed
            }),
            Property::sometimes(
                "a committed write asks and leaves the joining record",
                |_, s: &State| s.asked_past_the_record,
            ),
        ]
    }
}
