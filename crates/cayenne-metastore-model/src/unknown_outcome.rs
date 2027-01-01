// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A commit whose outcome is unknown, on the instance that writes the dataset.
//!
//! A refresh appends source batches in order. It plans each from the rows a
//! query of the table returns (its cursor), and plans the next only once its
//! write has returned. A commit's response can be lost after it landed, or
//! before, with a copy of the request still in flight that can land later while
//! the head is at the version it expects. Either way the log accepts no change
//! and recovers in the background from the head: a commit the head shows landed
//! resumes the log; any other finding takes the log over at a new generation,
//! which moves the head off the version an in-flight copy expects, and resumes
//! from what committed. The write learns its outcome from the catalog once the
//! log has recovered, and only then publishes its rows to the table or
//! discards them; queries of the table answer what it has published.
//!
//! Modes: `wait` is the design. `stale-read` lets a catalog read answer the
//! state from before the unknown commit while the log recovers, so the write
//! can learn its outcome from that state; `no-fence` resumes a log whose commit
//! did not land without moving the head. Each must find the failure its
//! safeguard prevents.
//!
//! Under a writer lease the recovery takes two steps. `ReadBack` is the
//! location answering again, which asks the lease to take the log over;
//! `TakeOver`, by this instance or the one the lease passed to, raises the
//! head's generation and goes on from what committed. Between them a copy still
//! in flight can land, so the log answers no catalog read: the write learns
//! its outcome only after the takeover. The table that was open when the commit
//! was lost writes nothing more: `Reload` replaces it with one opened from the
//! state the log serves.
//!
//! Lease modes: `lease` is the design. `lease-early-read` serves what the log
//! read back before the takeover, so a write can find its commit absent that
//! lands afterwards. `lease-no-bump` takes the log over without moving the
//! head, and `lease-stale-takeover` goes on from the state read back before the
//! takeover instead of replaying the log. Each control must find its failure.

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// How many source batches the refresh appends.
    bound: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub struct State {
    /// The committed appends, by source batch, in commit order.
    log: Vec<u8>,
    /// The head's version: a conditional write lands only at the version it
    /// expects. It rises with every commit and every takeover.
    version: u8,
    /// The catalog state as of the last commit the log resolved: what a
    /// catalog read answers while the log recovers, in `stale-read`.
    resolved: Vec<u8>,
    /// What the table has published, which queries of it answer.
    published: Vec<u8>,
    /// The batch the refresh will append next, from the cursor it read.
    planned: Option<u8>,
    /// The write whose commit's outcome is unknown, waiting to learn it.
    pending: Option<u8>,
    /// The commit whose outcome is unknown: its batch and the version it
    /// expects. The log accepts no change while it is set.
    unknown: Option<(u8, u8)>,
    /// A copy of a lost request still on its way to the store.
    in_flight: Option<(u8, u8)>,
    /// How many responses were lost; at most `bound`, which keeps the graph
    /// finite.
    losses: u8,
    /// A copy of an unknown commit landed after the log resumed.
    revived: bool,
    /// Witnesses.
    observed: bool,
    fenced: bool,
    late_copy_fenced: bool,
    /// Under a lease: the location answers again, and the takeover has not
    /// happened yet.
    awaits_takeover: bool,
    /// Under a lease: the open table predates the recovery, so it writes
    /// nothing until `Reload` replaces it.
    superseded: bool,
    /// Under a lease: the version the pending write's commit expects, which
    /// tells one attempt at a batch from a later one.
    pending_expects: Option<u8>,
    /// The last commit whose write read it back as absent: its batch and the
    /// version it expects.
    absent: Option<(u8, u8)>,
    /// A commit read back as absent is in the log all the same.
    absent_landed: bool,
    /// Witness: a copy landed between the read-back and the takeover.
    landed_between: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The refresh reads its cursor with a query and plans the next batch.
    Plan,
    /// The commit of the planned batch is acknowledged and published.
    Commit,
    /// The commit lands, and its response is lost.
    CommitLostLanded,
    /// The response is lost before the commit lands; a copy is still in flight.
    CommitLostInFlight,
    /// The in-flight copy reaches the store.
    Deliver,
    /// The in-flight copy is lost.
    Drop,
    /// The log recovers from the head.
    Recover,
    /// The pending write learns its outcome from the catalog and publishes its
    /// rows if its commit is there.
    Learn,
    /// Under a lease: the location answers again, and the log asks its lease to
    /// take it over.
    ReadBack,
    /// Under a lease: the lease's holder takes the log over at a new
    /// generation.
    TakeOver,
    /// Under a lease: the dataset's table is opened again from the state the
    /// log serves, and the refresh starts over from it.
    Reload,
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
    fn leased(&self) -> bool {
        self.mode.starts_with("lease")
    }
    /// The initial state, for a replay.
    #[must_use]
    pub fn init(&self) -> State {
        self.init_states().remove(0)
    }
    /// The state after `action`, or `None` when the model does not enable it.
    #[must_use]
    pub fn step(&self, state: &State, action: &Action) -> Option<State> {
        let mut enabled = Vec::new();
        self.actions(state, &mut enabled);
        if enabled.contains(action) {
            self.next_state(state, action.clone())
        } else {
            None
        }
    }
    /// Whether `state` keeps the `always` property named `name`; `None` for a
    /// name that is not one.
    #[must_use]
    pub fn keeps(&self, state: &State, name: &str) -> Option<bool> {
        match name {
            NEVER_TWICE => Some(never_twice(state)),
            NEVER_REVIVED => Some(!state.revived),
            NEVER_ABSENT => Some(!state.absent_landed),
            SERVES_COMMITTED => Some(serves_committed(state)),
            _ => None,
        }
    }
}

const NEVER_TWICE: &str = "logical write never applied twice";
const NEVER_REVIVED: &str = "unknown commit never lands after the log resumes";
const NEVER_ABSENT: &str = "commit read back as absent never lands";
const SERVES_COMMITTED: &str = "reloaded table serves exactly what committed";

/// Once the takeover is done and the table reloaded, queries answer the log.
fn serves_committed(state: &State) -> bool {
    state.unknown.is_some()
        || state.awaits_takeover
        || state.superseded
        || state.pending.is_some()
        || state.published == state.log
}

fn never_twice(state: &State) -> bool {
    let mut seen = state.log.clone();
    seen.sort_unstable();
    seen.dedup();
    seen.len() == state.log.len()
}

/// What a replay of the real engine can observe of a state.
impl State {
    /// The committed appends, by source batch, in commit order.
    #[must_use]
    pub fn log(&self) -> &[u8] {
        &self.log
    }
    /// What queries of the table answer.
    #[must_use]
    pub fn published(&self) -> &[u8] {
        &self.published
    }
    /// Whether a commit's outcome is unknown and the log is reading its state
    /// back.
    #[must_use]
    pub fn reading_back(&self) -> bool {
        self.unknown.is_some()
    }
    /// Whether a write is waiting to learn its commit's outcome.
    #[must_use]
    pub fn write_pending(&self) -> bool {
        self.pending.is_some()
    }
    /// Whether the log waits for its lease's takeover, answering no catalog
    /// read.
    #[must_use]
    pub fn awaits_takeover(&self) -> bool {
        self.awaits_takeover
    }
    /// The batch the refresh planned and has not committed yet.
    #[must_use]
    pub fn planned(&self) -> Option<u8> {
        self.planned
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            version: 0,
            resolved: vec![],
            published: vec![],
            planned: None,
            pending: None,
            unknown: None,
            in_flight: None,
            losses: 0,
            revived: false,
            observed: false,
            fenced: false,
            late_copy_fenced: false,
            awaits_takeover: false,
            superseded: false,
            pending_expects: None,
            absent: None,
            absent_landed: false,
            landed_between: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        let refresh_left = u8::try_from(state.published.len()).unwrap_or(u8::MAX) < self.bound;
        if state.planned.is_none() && state.pending.is_none() && refresh_left {
            actions.push(Action::Plan);
        }
        if state.planned.is_some()
            && state.unknown.is_none()
            && state.pending.is_none()
            && !state.awaits_takeover
            && !state.superseded
        {
            actions.push(Action::Commit);
            if state.losses < self.bound {
                actions.extend([Action::CommitLostLanded, Action::CommitLostInFlight]);
            }
        }
        if state.in_flight.is_some() {
            actions.extend([Action::Deliver, Action::Drop]);
        }
        if state.unknown.is_some() {
            actions.push(if self.leased() {
                Action::ReadBack
            } else {
                Action::Recover
            });
        }
        if state.awaits_takeover {
            actions.push(Action::TakeOver);
        }
        // The write in progress holds the old table until it returns.
        if state.superseded
            && !state.awaits_takeover
            && state.unknown.is_none()
            && state.pending.is_none()
        {
            actions.push(Action::Reload);
        }
        // A catalog read waits for the recovery, unless the control lets it
        // answer the state from before the unknown commit. Under a lease it
        // waits for the takeover, unless the control answers what was read
        // back before it.
        if state.pending.is_some()
            && (state.unknown.is_none() || self.mode("stale-read"))
            && (!state.awaits_takeover || self.mode("lease-early-read"))
        {
            actions.push(Action::Learn);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Plan => {
                // The cursor is how many batches the query returned.
                state.planned = Some(u8::try_from(state.published.len()).unwrap_or(u8::MAX));
            }
            Action::Commit => {
                let batch = state.planned.take()?;
                state.log.push(batch);
                state.version += 1;
                state.resolved.clone_from(&state.log);
                state.published.clone_from(&state.log);
            }
            Action::CommitLostLanded => {
                let batch = state.planned.take()?;
                state.losses += 1;
                state.pending = Some(batch);
                state.pending_expects = self.leased().then_some(state.version);
                state.unknown = Some((batch, state.version));
                state.log.push(batch);
                state.version += 1;
            }
            Action::CommitLostInFlight => {
                let batch = state.planned.take()?;
                state.losses += 1;
                state.pending = Some(batch);
                state.pending_expects = self.leased().then_some(state.version);
                state.unknown = Some((batch, state.version));
                state.in_flight = Some((batch, state.version));
            }
            Action::Deliver => {
                let (batch, expects) = state.in_flight.take()?;
                if state.version == expects {
                    state.log.push(batch);
                    state.version += 1;
                    if state.awaits_takeover {
                        state.landed_between = true;
                    } else if state.unknown.is_none() {
                        state.revived = true;
                    }
                    if state.absent == Some((batch, expects)) {
                        state.absent_landed = true;
                    }
                } else {
                    state.late_copy_fenced = true;
                }
            }
            Action::Drop => {
                state.in_flight = None;
            }
            Action::Recover => {
                let (batch, expects) = state.unknown.take()?;
                // Only this writer moves the head, so it moved past the
                // expected version exactly when the commit landed.
                let landed = state.version == expects + 1 && state.log.last() == Some(&batch);
                if landed {
                    state.observed = true;
                } else if !self.mode("no-fence") {
                    // A takeover at a new generation moves the head, so a copy
                    // still in flight fails its condition.
                    state.version += 1;
                    state.fenced = true;
                }
                state.resolved.clone_from(&state.log);
            }
            Action::Learn => {
                let batch = state.pending.take()?;
                let expects = state.pending_expects.take();
                // The catalog state the read answers: what committed once the
                // log has recovered, or, in `stale-read`, the state from before
                // the unknown commit while it recovers.
                if state.resolved.contains(&batch) {
                    state.published.clone_from(&state.resolved);
                } else if let Some(expects) = expects {
                    state.absent = Some((batch, expects));
                    state.absent_landed |= state.log.contains(&batch);
                }
            }
            Action::ReadBack => {
                state.unknown = None;
                state.awaits_takeover = true;
                state.superseded = true;
                state.resolved.clone_from(&state.log);
            }
            Action::TakeOver => {
                state.awaits_takeover = false;
                if !self.mode("lease-no-bump") {
                    state.version += 1;
                    state.fenced |= state
                        .pending
                        .is_some_and(|batch| !state.log.contains(&batch));
                }
                if !self.mode("lease-stale-takeover") {
                    state.resolved.clone_from(&state.log);
                }
            }
            Action::Reload => {
                state.published.clone_from(&state.resolved);
                state.planned = None;
                state.superseded = false;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(NEVER_TWICE, |_, s: &State| never_twice(s)),
            Property::always(NEVER_REVIVED, |_, s: &State| !s.revived),
            Property::sometimes("unlanded unknown commit is fenced", |_, s: &State| s.fenced),
            Property::sometimes("late copy refused after the takeover", |_, s: &State| {
                s.late_copy_fenced
            }),
            Property::sometimes("every batch committed once", |model: &Self, s: &State| {
                s.published.len() == usize::from(model.bound) && s.unknown.is_none()
            }),
        ];
        if self.leased() {
            properties.extend([
                Property::always(NEVER_ABSENT, |_, s: &State| !s.absent_landed),
                Property::always(SERVES_COMMITTED, |_, s: &State| serves_committed(s)),
                Property::sometimes(
                    "late copy lands between the read-back and the takeover",
                    |_, s: &State| s.landed_between,
                ),
            ]);
        } else {
            properties.push(Property::sometimes(
                "landed unknown commit resumes from the head",
                |_, s: &State| s.observed,
            ));
        }
        properties
    }
}
