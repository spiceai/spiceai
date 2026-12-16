// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Staged batches that carry hints for conflict detection, committed by the
//! one publisher of a dataset in groups.
//!
//! Each batch names the sequence it was staged against (`base`: the log's
//! length when its stager read) and what it depends on: nothing (`None`, a
//! blind append or a source change), the keys it read (`Keys`), or the whole
//! table (`WholeTable`, a write whose reads are a predicate). The publisher
//! commits a prefix of its queue as one record. Each batch in it is refused
//! when a commit after its base, or a batch accepted earlier into the same
//! record, wrote what it depends on: a key it names for `Keys`, anything for
//! `WholeTable`, never for `None`. A refused batch's stager stages it again
//! against the current log. Batches reach the queue in any order. A source
//! change is ordered by its slice instead: it waits until the slice's previous
//! batch has committed.
//!
//! Writers, one batch each, staged again at most `bound` times after a
//! refusal: two increments of `k0` (read `k0`, write `k0 + 1`; `Keys{k0}`), a
//! sum (read `k0` and `k1`, write `k1 := k0 + k1 + 1`; `WholeTable`), an append
//! of a new key (`None`), and two source changes of key `c` (`c := 1`, then
//! `c := 2`, in source order; `None`), both through slice 0.
//!
//! The properties are stated over what each batch read, not over its hint: a
//! committed batch read the values current when it committed, so the history
//! is the serial one of the commit order; the source's last change of `c` is
//! the one that holds; an append is never refused.
//!
//! Modes: `design`. Controls: `no-check` (the publisher ignores the hints),
//! `no-buffered-check` (it checks a batch against the committed log only, not
//! against batches accepted ahead of it into the same record),
//! `incomplete-footprint` (the sum names only `Keys{k1}`, missing the `k0` it
//! read), `shared-key-slices` (the second change of `c` comes through slice 1,
//! so nothing orders it after the first).

use stateright::{Model, Property};

const K0: usize = 0;
const K1: usize = 1;
const APPENDED: usize = 2;
const C: usize = 3;
const KEYS: usize = 4;

const INC_A: usize = 0;
const INC_B: usize = 1;
const SUM: usize = 2;
const APPEND: usize = 3;
const CHANGE_1: usize = 4;
const CHANGE_2: usize = 5;
const WRITERS: usize = 6;

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// How many times a refused batch is staged again.
    retries: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum DependsOn {
    None,
    Keys(&'static [usize]),
    WholeTable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Status {
    Idle,
    Queued,
    Committed,
    Refused,
}

/// A staged batch in the publisher's queue.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Staged {
    writer: usize,
    /// The log's length when the stager read.
    base: usize,
    /// The keys the batch read and the values it saw.
    reads: Vec<(usize, u8)>,
    /// The keys it writes and their values.
    writes: Vec<(usize, u8)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// The keys each committed batch wrote, in commit order.
    log: Vec<Vec<usize>>,
    /// The committed value of each key.
    values: [u8; KEYS],
    queue: Vec<Staged>,
    status: [Status; WRITERS],
    restaged: [u8; WRITERS],
    broken: Broken,
    seen: Seen,
}

/// What the properties rule out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Broken {
    /// A batch committed after a value it read had changed.
    stale: bool,
    append_refused: bool,
}

/// What the witnesses look for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Seen {
    grouped: bool,
    retried_commit: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// A writer stages its batch (again, after a refusal). It reaches the
    /// publisher's queue at the given position: stagers are separate
    /// instances, so a batch can arrive ahead of one staged before it.
    Stage(usize, usize),
    /// The publisher commits the first `n` batches of its queue as one record.
    Commit(usize),
}

const READ_CURRENT: &str = "a committed batch read the values current at its commit";
const SOURCE_LAST: &str = "the source's last change of a key is the one that holds";
const APPEND_ACCEPTED: &str = "an append is never refused";

impl Protocol {
    #[must_use]
    pub fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            retries: u8::try_from(bound).unwrap_or(u8::MAX),
        }
    }

    fn mode(&self, name: &str) -> bool {
        self.mode == name
    }

    fn depends_on(&self, writer: usize) -> DependsOn {
        match writer {
            INC_A | INC_B => DependsOn::Keys(&[K0]),
            SUM if self.mode("incomplete-footprint") => DependsOn::Keys(&[K1]),
            SUM => DependsOn::WholeTable,
            _ => DependsOn::None,
        }
    }

    /// The source slice a change comes through, and its number in the slice.
    fn slice(&self, writer: usize) -> Option<(u8, u8)> {
        match writer {
            CHANGE_1 => Some((0, 1)),
            CHANGE_2 if self.mode("shared-key-slices") => Some((1, 1)),
            CHANGE_2 => Some((0, 2)),
            _ => None,
        }
    }

    /// The writer of `slice`'s batch `number`, if any.
    fn slice_writer(&self, slice: (u8, u8)) -> Option<usize> {
        [CHANGE_1, CHANGE_2]
            .into_iter()
            .find(|&w| self.slice(w) == Some(slice))
    }

    fn stage(state: &State, writer: usize) -> Staged {
        let values = state.values;
        let (reads, written) = match writer {
            INC_A | INC_B => (vec![(K0, values[K0])], vec![(K0, values[K0] + 1)]),
            SUM => (
                vec![(K0, values[K0]), (K1, values[K1])],
                vec![(K1, values[K0] + values[K1] + 1)],
            ),
            APPEND => (vec![], vec![(APPENDED, 1)]),
            CHANGE_1 => (vec![], vec![(C, 1)]),
            _ => (vec![], vec![(C, 2)]),
        };
        Staged {
            writer,
            base: state.log.len(),
            reads,
            writes: written,
        }
    }

    /// Whether `batch` conflicts with the commits after its base or the
    /// batches accepted ahead of it into the record being built.
    fn conflicts(&self, state: &State, record: &[Vec<usize>], batch: &Staged) -> bool {
        if self.mode("no-check") {
            return false;
        }
        let since = state.log[batch.base..].iter();
        let ahead = record.iter().filter(|_| !self.mode("no-buffered-check"));
        let mut written = since.chain(ahead).flatten();
        match self.depends_on(batch.writer) {
            DependsOn::None => false,
            DependsOn::Keys(keys) => written.any(|k| keys.contains(k)),
            DependsOn::WholeTable => written.next().is_some(),
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            values: [0; KEYS],
            queue: vec![],
            status: [Status::Idle; WRITERS],
            restaged: [0; WRITERS],
            broken: Broken::default(),
            seen: Seen::default(),
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for writer in 0..WRITERS {
            let ready = match state.status[writer] {
                Status::Idle => true,
                Status::Refused => state.restaged[writer] < self.retries,
                Status::Queued | Status::Committed => false,
            };
            // The source makes its second change after its first.
            let in_source_order = writer != CHANGE_2 || state.status[CHANGE_1] != Status::Idle;
            if ready && in_source_order {
                for at in 0..=state.queue.len() {
                    actions.push(Action::Stage(writer, at));
                }
            }
        }
        for n in 1..=state.queue.len() {
            actions.push(Action::Commit(n));
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Stage(writer, at) => {
                if state.status[writer] == Status::Refused {
                    state.restaged[writer] += 1;
                }
                state.status[writer] = Status::Queued;
                let staged = Self::stage(&state, writer);
                state.queue.insert(at, staged);
            }
            Action::Commit(n) => {
                let group: Vec<Staged> = state.queue.drain(..n).collect();
                let mut held = vec![];
                let mut record: Vec<Vec<usize>> = vec![];
                for batch in group {
                    // A slice's batch waits for the slice's previous batch.
                    if let Some((slice, number)) = self.slice(batch.writer)
                        && number > 1
                        && self
                            .slice_writer((slice, number - 1))
                            .is_some_and(|w| state.status[w] != Status::Committed)
                    {
                        held.push(batch);
                        continue;
                    }
                    if self.conflicts(&state, &record, &batch) {
                        state.status[batch.writer] = Status::Refused;
                        state.broken.append_refused |= batch.writer == APPEND;
                        continue;
                    }
                    if batch.reads.iter().any(|&(k, v)| state.values[k] != v) {
                        state.broken.stale = true;
                    }
                    for &(k, v) in &batch.writes {
                        state.values[k] = v;
                    }
                    state.seen.retried_commit |= state.restaged[batch.writer] > 0;
                    state.status[batch.writer] = Status::Committed;
                    record.push(batch.writes.iter().map(|&(k, _)| k).collect());
                }
                state.seen.grouped |= record.len() > 1;
                // The record is accepted: its batches join the log in order.
                state.log.extend(record);
                held.append(&mut state.queue);
                state.queue = held;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(READ_CURRENT, |_, s: &State| !s.broken.stale),
            Property::always(SOURCE_LAST, |_, s: &State| {
                s.status[CHANGE_1] != Status::Committed
                    || s.status[CHANGE_2] != Status::Committed
                    || s.values[C] == 2
            }),
            Property::always(APPEND_ACCEPTED, |_, s: &State| !s.broken.append_refused),
            Property::sometimes("every writer commits", |_, s: &State| {
                s.status.iter().all(|&st| st == Status::Committed)
            }),
            Property::sometimes("a record carries several batches", |_, s: &State| {
                s.seen.grouped
            }),
            Property::sometimes(
                "a refused batch commits once staged again",
                |_, s: &State| s.seen.retried_commit,
            ),
        ]
    }
}
