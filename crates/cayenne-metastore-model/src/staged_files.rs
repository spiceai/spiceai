// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The data files of batches staged on one instance and committed by the
//! dataset's one publisher, against the publisher's orphan sweep.
//!
//! A stager writes each batch's one data file into the table's shared
//! directory and sends the batch's declaration to the publisher, again while
//! it has no answer. Declarations arrive in any order, or are lost, and reach
//! the publisher of the lease generation current when they arrive. The stager
//! holds nothing once it sends: only the publisher's process can keep a file
//! from its sweep, and only once the declaration has arrived.
//!
//! On arrival the publisher holds the batch's file and reads whether the
//! store has it. Its commit, under the write lock, answers a batch the log
//! already names as committed; otherwise it refuses the batch when the record
//! would name a retired file, or when the file is missing (it trusts the
//! arrival read only while its process has deleted nothing since, and reads
//! again otherwise); otherwise it names the file and acknowledges the batch.
//! The commit ends the hold.
//!
//! The orphan sweep deletes nothing itself. It plans from its process's view
//! of the log (every written file it does not name, retire or hold), then
//! commits the plan as a retirement through the log's fenced publication,
//! leaving out any file a commit has named since the plan. The retirement
//! sweep deletes a retired file at any later time. A takeover starts a new
//! publisher; the former one keeps its view and its plan and may still try to
//! commit it, and its arrivals are lost.
//!
//! The age floor is not modelled: every file is old enough. It keeps a batch
//! from being refused whose file the sweep retired before its declaration
//! arrived; the properties hold without it.
//!
//! Modes: `design`. Controls, each removing one rule: `no-retired-check` (the
//! record names a retired file), `retire-stale-view` (the retirement keeps a
//! file a commit named after the plan), `unfenced-sweep` (a former
//! publisher's retirement commits).

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// Batches the stager stages.
    bound: u8,
}

/// What happened to one batch's data file.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent facts about one file: a broken rule can make a named file retired"
)]
pub struct File {
    written: bool,
    /// A committed record names it.
    named: bool,
    /// A committed retirement names it.
    retired: bool,
    deleted: bool,
}

/// A declaration the publisher received and has not committed yet.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Arrival {
    batch: u8,
    /// Whether the store held the file when it arrived.
    present: bool,
    /// The process's delete count when it was read.
    deletes: u8,
}

/// One publisher process: its generation is its index.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Publisher {
    /// The files it holds (batch numbers).
    holds: Vec<u8>,
    arrivals: Vec<Arrival>,
    /// The batches it would retire.
    plan: Option<Vec<u8>>,
    /// The files a former publisher's view names, frozen at the takeover;
    /// `None` for the current publisher, which reads the log.
    view: Option<Vec<u8>>,
    /// Deletes this process has sent.
    deletes: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// Indexed by batch number - 1.
    files: Vec<File>,
    staged: u8,
    /// Declarations in flight.
    submissions: Vec<u8>,
    acked: Vec<u8>,
    publishers: Vec<Publisher>,
    losses: u8,
    resends: u8,
    /// Witnesses.
    refused_retired: bool,
    orphan_retired: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The stager writes its next batch's file and sends the declaration.
    Stage,
    /// The stager sends an unanswered batch again.
    Resend(u8),
    /// A declaration arrives at the current publisher.
    Deliver(usize),
    Lose(usize),
    /// The current publisher commits one of its arrivals.
    Commit(usize),
    /// A publisher plans a retirement from its view.
    Plan(usize),
    /// A publisher commits its planned retirement.
    Retire(usize),
    /// A publisher deletes a retired file.
    Delete(usize, u8),
    TakeOver,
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
}

const NOT_DANGLING: &str = "a named file is never retired or deleted";
const ACKED_NAMED: &str = "an acknowledged batch's file is named";

fn file(state: &State, batch: u8) -> &File {
    &state.files[usize::from(batch) - 1]
}

fn file_mut(state: &mut State, batch: u8) -> &mut File {
    &mut state.files[usize::from(batch) - 1]
}

fn current(state: &State) -> usize {
    state.publishers.len() - 1
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            files: vec![File::default(); usize::from(self.bound)],
            staged: 0,
            submissions: vec![],
            acked: vec![],
            publishers: vec![Publisher::default()],
            losses: 0,
            resends: 0,
            refused_retired: false,
            orphan_retired: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.staged < self.bound {
            actions.push(Action::Stage);
        }
        if state.resends < 2 {
            for b in 1..=state.staged {
                if !state.acked.contains(&b) && !state.submissions.contains(&b) {
                    actions.push(Action::Resend(b));
                }
            }
        }
        for i in 0..state.submissions.len() {
            actions.push(Action::Deliver(i));
            if state.losses < 1 {
                actions.push(Action::Lose(i));
            }
        }
        let now = current(state);
        for i in 0..state.publishers[now].arrivals.len() {
            actions.push(Action::Commit(i));
        }
        for (g, publisher) in state.publishers.iter().enumerate() {
            if publisher.plan.is_none() {
                actions.push(Action::Plan(g));
            } else {
                actions.push(Action::Retire(g));
            }
            for b in 1..=state.staged {
                let f = file(state, b);
                if f.retired && !f.deleted {
                    actions.push(Action::Delete(g, b));
                }
            }
        }
        if state.publishers.len() < 2 {
            actions.push(Action::TakeOver);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Stage => {
                state.staged += 1;
                let b = state.staged;
                file_mut(&mut state, b).written = true;
                state.submissions.push(b);
            }
            Action::Resend(b) => {
                state.resends += 1;
                state.submissions.push(b);
            }
            Action::Deliver(i) => {
                let b = state.submissions.remove(i);
                let f = file(&state, b);
                let present = f.written && !f.deleted;
                let now = current(&state);
                let publisher = &mut state.publishers[now];
                if publisher.arrivals.iter().any(|a| a.batch == b) {
                    return Some(state);
                }
                if !publisher.holds.contains(&b) {
                    publisher.holds.push(b);
                }
                let deletes = publisher.deletes;
                publisher.arrivals.push(Arrival {
                    batch: b,
                    present,
                    deletes,
                });
            }
            Action::Lose(i) => {
                state.losses += 1;
                state.submissions.remove(i);
            }
            Action::Commit(i) => {
                let now = current(&state);
                let arrival = state.publishers[now].arrivals.remove(i);
                let b = arrival.batch;
                state.publishers[now].holds.retain(|&h| h != b);
                let f = file(&state, b).clone();
                if f.named {
                    if !state.acked.contains(&b) {
                        state.acked.push(b);
                    }
                    return Some(state);
                }
                let present = if arrival.deletes == state.publishers[now].deletes {
                    arrival.present
                } else {
                    f.written && !f.deleted
                };
                if f.retired && !self.mode("no-retired-check") {
                    state.refused_retired = true;
                    return Some(state);
                }
                if !present {
                    return Some(state);
                }
                file_mut(&mut state, b).named = true;
                state.acked.push(b);
            }
            Action::Plan(g) => {
                let publisher = &state.publishers[g];
                let plan = (1..=state.staged)
                    .filter(|&b| {
                        let f = file(&state, b);
                        let named = match &publisher.view {
                            Some(view) => view.contains(&b),
                            None => f.named,
                        };
                        f.written
                            && !f.deleted
                            && !f.retired
                            && !named
                            && !publisher.holds.contains(&b)
                    })
                    .collect::<Vec<_>>();
                state.publishers[g].plan = Some(plan);
            }
            Action::Retire(g) => {
                let plan = state.publishers[g].plan.take().unwrap_or_default();
                let fenced = g != current(&state);
                if fenced && !self.mode("unfenced-sweep") {
                    return Some(state);
                }
                // The retirement leaves out what its process's view of the log
                // names now: the log itself for the current publisher, the
                // frozen view for a former one (only an unfenced one gets here).
                let view = state.publishers[g].view.clone();
                for b in plan {
                    let f = file_mut(&mut state, b);
                    let named = view.as_ref().map_or(f.named, |v| v.contains(&b));
                    if named && !self.mode("retire-stale-view") {
                        continue;
                    }
                    f.retired = true;
                    state.orphan_retired = true;
                }
            }
            Action::Delete(g, b) => {
                file_mut(&mut state, b).deleted = true;
                state.publishers[g].deletes += 1;
            }
            Action::TakeOver => {
                let named: Vec<u8> = (1..=state.staged)
                    .filter(|&b| file(&state, b).named)
                    .collect();
                let former = &mut state.publishers[0];
                former.view = Some(named);
                former.arrivals.clear();
                state.publishers.push(Publisher::default());
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(NOT_DANGLING, |_, s: &State| {
                s.files
                    .iter()
                    .all(|f| !f.named || (!f.retired && !f.deleted))
            }),
            Property::always(ACKED_NAMED, |_, s: &State| {
                s.acked.iter().all(|&b| file(s, b).named)
            }),
            Property::sometimes(
                "a batch is refused because the sweep retired its file",
                |_, s: &State| s.refused_retired,
            ),
            Property::sometimes(
                "every batch acknowledged after a takeover",
                |model: &Self, s: &State| {
                    s.publishers.len() > 1 && s.acked.len() == usize::from(model.bound)
                },
            ),
            Property::sometimes("an unnamed file is retired", |_, s: &State| {
                s.orphan_retired
            }),
        ]
    }
}
