// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! An acknowledged row through a keyless update, an unrelated catalog commit,
//! a failed insert, and process recovery. The design owns both mutations in
//! one record and discards the buffered delete when the replacement fails.

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: &'static str,
}

impl Protocol {
    pub(crate) fn new(mode: &'static str) -> Self {
        Self { mode }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Row {
    #[default]
    Old,
    Missing,
    Replacement,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
enum Phase {
    #[default]
    Ready,
    DeleteBuffered,
    InsertBuffered,
    Finished,
    Failed,
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag tracks an independent protocol event in the explored state"
)]
pub(crate) struct State {
    /// The head's durable result, starting with one acknowledged log row.
    row: Row,
    phase: Phase,
    buffered_delete: bool,
    unrelated_attempted: bool,
    unrelated_refused: bool,
    restarted: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Action {
    StageDelete,
    StageInsert,
    CommitUpdate,
    FailInsert,
    CommitUnrelated,
    Restart,
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        match state.phase {
            Phase::Ready => actions.push(Action::StageDelete),
            Phase::DeleteBuffered => {
                actions.extend([Action::StageInsert, Action::FailInsert, Action::Restart]);
            }
            Phase::InsertBuffered => actions.extend([Action::CommitUpdate, Action::Restart]),
            Phase::Finished | Phase::Failed => {
                if !state.restarted {
                    actions.push(Action::Restart);
                }
            }
        }
        if !state.unrelated_attempted {
            actions.push(Action::CommitUnrelated);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::StageDelete => {
                state.phase = Phase::DeleteBuffered;
                state.buffered_delete = true;
                if self.mode == "split-delete" {
                    state.row = Row::Missing;
                }
            }
            Action::StageInsert => state.phase = Phase::InsertBuffered,
            Action::CommitUpdate => {
                state.row = Row::Replacement;
                state.buffered_delete = false;
                state.phase = Phase::Finished;
            }
            Action::FailInsert => {
                state.phase = Phase::Failed;
                if self.mode != "failed-abort" {
                    state.buffered_delete = false;
                }
            }
            Action::CommitUnrelated => {
                state.unrelated_attempted = true;
                if state.buffered_delete {
                    if (self.mode == "shared-buffer" && state.phase == Phase::DeleteBuffered)
                        || (self.mode == "failed-abort" && state.phase == Phase::Failed)
                    {
                        state.row = Row::Missing;
                        state.buffered_delete = false;
                    } else if self.mode == "shared-buffer" && state.phase == Phase::InsertBuffered {
                        state.row = Row::Replacement;
                        state.buffered_delete = false;
                        state.phase = Phase::Finished;
                    } else {
                        state.unrelated_refused = true;
                    }
                }
            }
            Action::Restart => {
                state.restarted = true;
                state.buffered_delete = false;
                state.phase = Phase::Finished;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(
                "an acknowledged row survives an update and recovery",
                |_, state: &State| state.row != Row::Missing,
            ),
            Property::sometimes("a replacement commits", |_, state: &State| {
                state.row == Row::Replacement
            }),
        ];
        if self.mode == "design" {
            properties.push(Property::sometimes(
                "an unrelated commit is refused during the update",
                |_, state: &State| state.unrelated_refused,
            ));
        }
        properties
    }
}
