// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A staged batch's stamp check against orphan sweeps across takeovers,
//! including a takeover by the process that wrote the dataset before.
//!
//! A stager writes a batch's data file at the store's present (its stamp) and
//! its publisher holds the file from then on, so that publisher's own sweeps
//! keep it. Another process's sweep does not know the hold. A sweep measures
//! ages against the log head's store time, notes that time in its process's
//! cache under the writer generation it believes it writes at, and retires,
//! through the fenced log, every file it does not name, retire or hold whose
//! store time is older than the age floor before the head time. A retired
//! file is deleted at any later time, and its retired row goes with its
//! delete: from then on nothing in the log says the file is gone.
//!
//! The publisher checks a held batch's stamp instead of reading the store:
//! the batch is refused when its stamp is more than the maximum age before the
//! swept time, which is the cached time while the cache is of the generation
//! the check reads, and the head's time read afresh otherwise. The maximum
//! age is below the floor, so a batch that passes is of a file younger than
//! the floor at any sweep the swept time covers. The check reads the
//! generation after any takeover of its process in flight ends.
//!
//! The batch is checked by the publisher's table, which was opened at one of
//! its process's generations. The table's write gate allows a write only
//! while its process still writes at that generation. After the check the
//! round reserves the batch's sequence through the gate, then buffers the
//! batch in the log, and its commit, through the fenced log, refuses a file
//! the log names as retired and acknowledges the batch once a record names
//! its file. A takeover by a process drops what that process buffered and
//! did not commit. A takeover and a commit do not overlap. A process reopens
//! its table at the generation it writes at, any time after a takeover.
//!
//! A takeover is two steps: it begins, and later installs a new generation
//! for its process. A process learns that another took the dataset over only
//! when one of its commits fails.
//!
//! Modes:
//! - `gate`: the gate is checked when the sequence is reserved and again
//!   when the batch is buffered, under the log.
//! - `reservation-gate-only` (control): the gate is checked when the sequence
//!   is reserved only.
//! - `gate-unbound` (control): as `gate`, with the buffering check asking
//!   only whether the process writes the dataset, not whether it still writes
//!   at the generation the batch's table was opened at.
//! - `gate-ignores-generation` (control): as `gate`, with the swept time
//!   cached across generations.
//! - `takeover-keeps-buffer` (control): as `gate`, with a takeover keeping
//!   what its process buffered.

use stateright::{Model, Property};

/// How far a stamp may trail the swept time.
const MAX_AGE: u8 = 1;
/// How old, against the head's time, a file a sweep retires is.
const FLOOR: u8 = 2;
/// The store's clock runs to this.
const MAX_CLOCK: u8 = 3;
/// Generations installed, the first included.
const MAX_GENERATIONS: usize = 3;
/// The processes that can write the dataset.
const PROCESSES: usize = 2;

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// Batches the stager stages.
    bound: u8,
}

/// One batch's data file.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent facts about one file: a broken rule can make a named file deleted"
)]
pub struct File {
    written: bool,
    /// The store's time when it wrote the file.
    written_at: u8,
    /// A committed record names it.
    named: bool,
    /// The log holds its retired row.
    retired: bool,
    deleted: bool,
}

/// Where a held batch is in its publisher's round.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Step {
    /// Waiting for its stamp check.
    Arrived,
    /// Its stamp check passed, by the table opened at this generation.
    Checked(u8),
    /// Its sequence was reserved through that table's gate.
    Reserved(u8),
    /// It is buffered in the log, to be committed.
    Buffered,
}

/// A batch its publisher holds and has not committed.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Arrival {
    batch: u8,
    stamp: u8,
    step: Step,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Process {
    /// The generation it believes it writes at.
    known: Option<u8>,
    /// The generation its table was opened at.
    opened: Option<u8>,
    /// The swept time it caches, and the generation it was noted at.
    swept: Option<(u8, u8)>,
    holds: Vec<u8>,
    arrivals: Vec<Arrival>,
    /// A takeover of its is in flight.
    taking_over: bool,
}

impl Process {
    /// Whether the gate of a table opened at `opened` allows a write.
    fn gate_allows(&self, opened: u8) -> bool {
        self.known == Some(opened)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Each witness is its own fact about the paths explored"
)]
pub struct State {
    clock: u8,
    /// The store's time on the log head, written by every commit and takeover.
    head_time: u8,
    /// The process each generation installed, by generation.
    generations: Vec<u8>,
    processes: Vec<Process>,
    /// Indexed by batch number - 1.
    files: Vec<File>,
    staged: u8,
    acked: Vec<u8>,
    /// Witnesses.
    refused_for_age: bool,
    refused_by_gate: bool,
    acked_after_retake: bool,
    unnamed_deleted: bool,
    dropped_by_takeover: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Tick,
    /// The first process's stager writes its next batch.
    Stage,
    /// A process's stamp check of one of its arrivals.
    Check(usize, usize),
    /// A process reserves a checked arrival's sequence through its table's gate.
    Reserve(usize, usize),
    /// A process buffers one of its reserved arrivals in the log.
    Buffer(usize, usize),
    /// A process commits one of its buffered arrivals.
    Commit(usize, usize),
    /// A process reopens its table at the generation it writes at.
    Reopen(usize),
    /// A process's orphan sweep, planned and committed.
    Sweep(usize),
    Delete(u8),
    BeginTakeOver(usize),
    EndTakeOver(usize),
}

impl Protocol {
    #[must_use]
    pub fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound: u8::try_from(bound).unwrap_or(u8::MAX),
        }
    }
    /// Whether buffering checks the gate.
    fn gates_buffering(&self) -> bool {
        self.mode != "reservation-gate-only"
    }
    /// Whether that check compares the table's generation.
    fn gate_binds(&self) -> bool {
        self.mode != "gate-unbound"
    }
    fn keys_by_generation(&self) -> bool {
        self.mode != "gate-ignores-generation"
    }
    /// Whether a takeover drops what its process buffered.
    fn takeover_drops_buffer(&self) -> bool {
        self.mode != "takeover-keeps-buffer"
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

fn current_generation(state: &State) -> u8 {
    u8::try_from(state.generations.len() - 1).unwrap_or(u8::MAX)
}

fn writer(state: &State) -> usize {
    usize::from(state.generations[state.generations.len() - 1])
}

/// Drop arrival `i` of process `p`, ending its hold.
fn refuse(state: &mut State, p: usize, i: usize) {
    let arrival = state.processes[p].arrivals.remove(i);
    state.processes[p].holds.retain(|&b| b != arrival.batch);
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let mut processes = vec![Process::default(); PROCESSES];
        processes[0].known = Some(0);
        processes[0].opened = Some(0);
        vec![State {
            clock: 0,
            head_time: 0,
            generations: vec![0],
            processes,
            files: vec![File::default(); usize::from(self.bound)],
            staged: 0,
            acked: vec![],
            refused_for_age: false,
            refused_by_gate: false,
            acked_after_retake: false,
            unnamed_deleted: false,
            dropped_by_takeover: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.clock < MAX_CLOCK {
            actions.push(Action::Tick);
        }
        if state.staged < self.bound && state.processes[0].known.is_some() {
            actions.push(Action::Stage);
        }
        for (p, process) in state.processes.iter().enumerate() {
            for (i, arrival) in process.arrivals.iter().enumerate() {
                match arrival.step {
                    Step::Arrived if !process.taking_over => actions.push(Action::Check(p, i)),
                    Step::Checked(_) => actions.push(Action::Reserve(p, i)),
                    Step::Reserved(_) if !process.taking_over => {
                        actions.push(Action::Buffer(p, i));
                    }
                    Step::Buffered if !process.taking_over => {
                        actions.push(Action::Commit(p, i));
                    }
                    _ => {}
                }
            }
            if process.known.is_some() && process.opened != process.known {
                actions.push(Action::Reopen(p));
            }
            if process.known.is_some() && !process.taking_over {
                actions.push(Action::Sweep(p));
            }
            if state.generations.len() < MAX_GENERATIONS
                && p != writer(state)
                && !state.processes.iter().any(|q| q.taking_over)
            {
                actions.push(Action::BeginTakeOver(p));
            }
            if process.taking_over {
                actions.push(Action::EndTakeOver(p));
            }
        }
        for b in 1..=state.staged {
            if file(state, b).retired {
                actions.push(Action::Delete(b));
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Tick => state.clock += 1,
            Action::Stage => {
                state.staged += 1;
                let b = state.staged;
                let at = state.clock;
                let f = file_mut(&mut state, b);
                f.written = true;
                f.written_at = at;
                let p = &mut state.processes[0];
                p.holds.push(b);
                p.arrivals.push(Arrival {
                    batch: b,
                    stamp: at,
                    step: Step::Arrived,
                });
            }
            Action::Check(p, i) => {
                let (Some(generation), Some(opened)) =
                    (state.processes[p].known, state.processes[p].opened)
                else {
                    refuse(&mut state, p, i);
                    return Some(state);
                };
                let cached = state.processes[p]
                    .swept
                    .filter(|&(_, at)| at == generation || !self.keys_by_generation());
                let swept = if let Some((ms, _)) = cached {
                    ms
                } else {
                    let ms = state.head_time;
                    note(&mut state.processes[p], ms, generation);
                    ms
                };
                if state.processes[p].arrivals[i].stamp + MAX_AGE < swept {
                    state.refused_for_age = true;
                    refuse(&mut state, p, i);
                } else {
                    state.processes[p].arrivals[i].step = Step::Checked(opened);
                }
            }
            Action::Reserve(p, i) => {
                let Step::Checked(opened) = state.processes[p].arrivals[i].step else {
                    return None;
                };
                if state.processes[p].gate_allows(opened) {
                    state.processes[p].arrivals[i].step = Step::Reserved(opened);
                } else {
                    state.refused_by_gate = true;
                    refuse(&mut state, p, i);
                }
            }
            Action::Buffer(p, i) => {
                let Step::Reserved(opened) = state.processes[p].arrivals[i].step else {
                    return None;
                };
                if self.gates_buffering() {
                    let allows = if self.gate_binds() {
                        state.processes[p].gate_allows(opened)
                    } else {
                        state.processes[p].known.is_some()
                    };
                    if !allows {
                        state.refused_by_gate = true;
                        refuse(&mut state, p, i);
                        return Some(state);
                    }
                }
                state.processes[p].arrivals[i].step = Step::Buffered;
            }
            Action::Commit(p, i) => {
                if state.processes[p].arrivals[i].step != Step::Buffered {
                    return None;
                }
                let now = current_generation(&state);
                if state.processes[p].known != Some(now) || writer(&state) != p {
                    // The head moved past its generation: the commit fails and
                    // the process learns it no longer writes the dataset.
                    state.processes[p].known = None;
                    refuse(&mut state, p, i);
                    return Some(state);
                }
                let b = state.processes[p].arrivals[i].batch;
                let f = file(&state, b).clone();
                if f.retired {
                    refuse(&mut state, p, i);
                    return Some(state);
                }
                refuse(&mut state, p, i);
                if !f.named {
                    file_mut(&mut state, b).named = true;
                    state.head_time = state.clock;
                }
                if !state.acked.contains(&b) {
                    state.acked.push(b);
                }
                if p == 0 && state.generations.len() > 2 {
                    state.acked_after_retake = true;
                }
            }
            Action::Reopen(p) => {
                let process = &mut state.processes[p];
                process.opened = process.known;
            }
            Action::Sweep(p) => {
                let Some(generation) = state.processes[p].known else {
                    return Some(state);
                };
                // Reads the head's time, and notes it before it looks at holds.
                let swept = state.head_time;
                note(&mut state.processes[p], swept, generation);
                let plan: Vec<u8> = (1..=state.staged)
                    .filter(|&b| {
                        let f = file(&state, b);
                        f.written
                            && !f.named
                            && !f.retired
                            && !f.deleted
                            && f.written_at + FLOOR < swept
                            && !state.processes[p].holds.contains(&b)
                    })
                    .collect();
                if plan.is_empty() {
                    return Some(state);
                }
                if generation != current_generation(&state) || writer(&state) != p {
                    state.processes[p].known = None;
                    return Some(state);
                }
                for b in plan {
                    file_mut(&mut state, b).retired = true;
                }
                state.head_time = state.clock;
            }
            Action::Delete(b) => {
                let f = file_mut(&mut state, b);
                f.deleted = true;
                f.retired = false;
                if !f.named {
                    state.unnamed_deleted = true;
                }
            }
            Action::BeginTakeOver(p) => state.processes[p].taking_over = true,
            Action::EndTakeOver(p) => {
                state.generations.push(u8::try_from(p).unwrap_or(u8::MAX));
                let generation = current_generation(&state);
                let process = &mut state.processes[p];
                process.taking_over = false;
                process.known = Some(generation);
                state.head_time = state.clock;
                if self.takeover_drops_buffer() {
                    while let Some(i) = state.processes[p]
                        .arrivals
                        .iter()
                        .position(|a| a.step == Step::Buffered)
                    {
                        state.dropped_by_takeover = true;
                        refuse(&mut state, p, i);
                    }
                }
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
            Property::sometimes("a batch is refused for its stamp's age", |_, s: &State| {
                s.refused_for_age
            }),
            Property::sometimes(
                "a batch is refused by its table's write gate",
                |_, s: &State| s.refused_by_gate,
            ),
            Property::sometimes(
                "a batch is acknowledged after its process took the dataset back",
                |_, s: &State| s.acked_after_retake,
            ),
            Property::sometimes("an unnamed file is deleted", |_, s: &State| {
                s.unnamed_deleted
            }),
            Property::sometimes(
                "a takeover drops a batch its process buffered",
                |_, s: &State| s.dropped_by_takeover,
            ),
        ]
    }
}

/// Note swept time `ms` at `generation`, keeping the later time within one
/// generation.
fn note(process: &mut Process, ms: u8, generation: u8) {
    process.swept = Some(match process.swept {
        Some((known, at)) if at == generation => (known.max(ms), generation),
        _ => (ms, generation),
    });
}
