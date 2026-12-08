// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Stagers submit batches to the one publisher of a dataset.
//!
//! Each stager owns one slice of the source (a source partition or key range)
//! and stages its batches in order: batch `b` of slice `s` carries its rows and
//! the slice's source position `b`. It sends each batch to the publisher, the
//! lease holder, and sends it again while it has no acknowledgement. Messages
//! are delivered in order per stager, can be lost, and reach only the
//! publisher of the current lease generation.
//!
//! The publisher queues what it receives and commits the queue as one record:
//! it drops a batch the log already holds (the log records every batch id),
//! holds back a batch whose slice predecessor is not committed, assigns
//! sequence numbers in commit order, and records each slice's position with
//! that slice's rows. It acknowledges a batch only once the record holding it
//! is accepted. Acknowledgements can be lost. A takeover starts a publisher at
//! a new generation, which reads the batch ids from the log; the stagers send
//! their unacknowledged batches to it.
//!
//! A publisher at its bound answers a send `busy`, which the stager treats
//! as unsent and resends. That is a lost submission here when the commit
//! never starts, and a lost acknowledgement when it starts anyway (its
//! sender gave up waiting as the commit began): both are already actions.
//!
//! Modes: `design`. Controls, each removing one rule: `no-dedup` (the publisher
//! commits a batch the log already holds), `no-dedup-read` (the batch ids are
//! kept only in the publisher's memory, so a new publisher starts without
//! them), `stamp-at-staging` (each stager numbers its own batches),
//! `ack-before-accept` (the publisher acknowledges a batch when it queues it),
//! `position-apart` (the publisher commits the positions in one record and the
//! rows in the next).

use stateright::{Model, Property};

/// Slices (one stager each).
const SLICES: u8 = 2;

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// Batches per slice.
    bound: u8,
}

/// A batch: (slice, batch number from 1).
type Batch = (u8, u8);

/// One committed row batch and the sequence number it got.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Committed {
    batch: Batch,
    seq: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// Row batches in commit order.
    log: Vec<Committed>,
    /// The highest source position committed per slice.
    positions: [u8; SLICES as usize],
    /// The lease generation; only its publisher receives and commits.
    generation: u8,
    /// The publisher's queue, in arrival order.
    queue: Vec<Batch>,
    /// The batch ids the publisher knows are committed.
    known: Vec<Batch>,
    /// `position-apart`: rows whose positions were committed and whose own
    /// record has not been yet.
    rows_pending: Vec<Batch>,
    /// Submissions in flight, by stager, in order.
    submissions: [Vec<Batch>; SLICES as usize],
    /// Acknowledgements in flight.
    acks: Vec<Batch>,
    /// Per slice: how many batches the stager has staged and sent.
    staged: [u8; SLICES as usize],
    /// Per slice: the acknowledged batches.
    acked: [Vec<u8>; SLICES as usize],
    /// For `stamp-at-staging`: the next number each stager gives.
    stager_seq: [u8; SLICES as usize],
    /// How many messages were lost, resent, and taken over; bounded.
    losses: u8,
    resends: u8,
    takeovers: u8,
    /// Witnesses.
    duplicate_dropped: bool,
    grouped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// A stager stages its next batch and sends it.
    Stage(u8),
    /// A stager sends an unacknowledged batch again.
    Resend(Batch),
    /// The oldest submission of a stager arrives.
    Deliver(u8),
    /// The oldest submission of a stager is lost.
    LoseSubmission(u8),
    /// The publisher commits its queue.
    Commit,
    /// `position-apart`: the record with the rows.
    CommitRows,
    /// An acknowledgement arrives.
    DeliverAck(usize),
    /// An acknowledgement is lost.
    LoseAck(usize),
    /// Another instance takes the lease over; the publisher's memory is lost.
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
    fn in_log(state: &State, batch: Batch) -> bool {
        state.log.iter().any(|c| c.batch == batch)
    }
}

const ACKED_DURABLE: &str = "an acknowledged batch is committed";
const EXACTLY_ONCE: &str = "a batch is committed at most once";
const SLICE_ORDER: &str = "a slice's batches commit in order";
const POSITION: &str = "a slice's position never passes its committed rows";
const SEQ_ORDER: &str = "sequence numbers rise in commit order";

/// How many of `slice`'s batches the log holds, counted from batch 1 without
/// a gap.
fn contiguous(state: &State, slice: u8) -> u8 {
    let mut count = 0;
    while state.log.iter().any(|c| c.batch == (slice, count + 1)) {
        count += 1;
    }
    count
}

fn acked_durable(state: &State) -> bool {
    (0..SLICES).all(|s| {
        state.acked[usize::from(s)]
            .iter()
            .all(|&b| Protocol::in_log(state, (s, b)))
    })
}

fn exactly_once(state: &State) -> bool {
    state
        .log
        .iter()
        .enumerate()
        .all(|(i, c)| !state.log[..i].iter().any(|d| d.batch == c.batch))
}

fn slice_order(state: &State) -> bool {
    (0..SLICES).all(|s| {
        let mut last = 0;
        state.log.iter().filter(|c| c.batch.0 == s).all(|c| {
            let ok = c.batch.1 > last;
            last = last.max(c.batch.1);
            ok
        })
    })
}

fn position(state: &State) -> bool {
    (0..SLICES).all(|s| state.positions[usize::from(s)] <= contiguous(state, s))
}

fn seq_order(state: &State) -> bool {
    state.log.windows(2).all(|w| w[0].seq < w[1].seq)
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            positions: [0; SLICES as usize],
            generation: 0,
            queue: vec![],
            known: vec![],
            rows_pending: vec![],
            submissions: Default::default(),
            acks: vec![],
            staged: [0; SLICES as usize],
            acked: Default::default(),
            stager_seq: [0; SLICES as usize],
            losses: 0,
            resends: 0,
            takeovers: 0,
            duplicate_dropped: false,
            grouped: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        for s in 0..SLICES {
            let i = usize::from(s);
            if state.staged[i] < self.bound {
                actions.push(Action::Stage(s));
            }
            if state.resends < 2 {
                for b in 1..=state.staged[i] {
                    if !state.acked[i].contains(&b) && !state.submissions[i].contains(&(s, b)) {
                        actions.push(Action::Resend((s, b)));
                    }
                }
            }
            if !state.submissions[i].is_empty() {
                actions.push(Action::Deliver(s));
                if state.losses < 1 {
                    actions.push(Action::LoseSubmission(s));
                }
            }
        }
        if !state.queue.is_empty() && state.rows_pending.is_empty() {
            actions.push(Action::Commit);
        }
        if !state.rows_pending.is_empty() {
            actions.push(Action::CommitRows);
        }
        for i in 0..state.acks.len() {
            actions.push(Action::DeliverAck(i));
            if state.losses < 1 {
                actions.push(Action::LoseAck(i));
            }
        }
        if state.takeovers < 1 {
            actions.push(Action::TakeOver);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Stage(s) => {
                let i = usize::from(s);
                state.staged[i] += 1;
                state.submissions[i].push((s, state.staged[i]));
            }
            Action::Resend(batch) => {
                state.resends += 1;
                state.submissions[usize::from(batch.0)].push(batch);
            }
            Action::Deliver(s) => {
                let batch = state.submissions[usize::from(s)].remove(0);
                if !state.queue.contains(&batch) {
                    state.queue.push(batch);
                }
                if self.mode("ack-before-accept") && !state.acks.contains(&batch) {
                    state.acks.push(batch);
                }
            }
            Action::LoseSubmission(s) => {
                state.losses += 1;
                state.submissions[usize::from(s)].remove(0);
            }
            Action::Commit => {
                // Drop what the log holds, as the publisher knows it.
                let queue = std::mem::take(&mut state.queue);
                let mut record: Vec<Batch> = vec![];
                let mut held = vec![];
                for batch in queue {
                    let known = state.known.contains(&batch);
                    if known && !self.mode("no-dedup") {
                        state.duplicate_dropped = true;
                        // Already committed: acknowledge it again.
                        if !state.acks.contains(&batch) {
                            state.acks.push(batch);
                        }
                        continue;
                    }
                    // A batch waits for its slice predecessor to commit.
                    let previous = (batch.0, batch.1 - 1);
                    if batch.1 > 1
                        && !state.known.contains(&previous)
                        && !record.contains(&previous)
                    {
                        held.push(batch);
                        continue;
                    }
                    record.push(batch);
                }
                state.queue = held;
                if record.is_empty() {
                    return Some(state);
                }
                state.grouped |= record.len() > 1;
                if self.mode("position-apart") {
                    for &(s, b) in &record {
                        let p = &mut state.positions[usize::from(s)];
                        *p = (*p).max(b);
                    }
                    state.rows_pending = record;
                    return Some(state);
                }
                self.append(&mut state, &record);
            }
            Action::CommitRows => {
                let record = std::mem::take(&mut state.rows_pending);
                self.append(&mut state, &record);
            }
            Action::DeliverAck(i) => {
                let (s, b) = state.acks.remove(i);
                let acked = &mut state.acked[usize::from(s)];
                if !acked.contains(&b) {
                    acked.push(b);
                    acked.sort_unstable();
                }
            }
            Action::LoseAck(i) => {
                state.losses += 1;
                state.acks.remove(i);
            }
            Action::TakeOver => {
                state.takeovers += 1;
                state.generation += 1;
                // The old publisher's queue, pending rows and messages to it
                // are gone; the new one reads the batch ids from the log.
                state.queue.clear();
                state.rows_pending.clear();
                for submissions in &mut state.submissions {
                    submissions.clear();
                }
                state.known = if self.mode("no-dedup-read") {
                    vec![]
                } else {
                    state.log.iter().map(|c| c.batch).collect()
                };
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(ACKED_DURABLE, |_, s: &State| acked_durable(s)),
            Property::always(EXACTLY_ONCE, |_, s: &State| exactly_once(s)),
            Property::always(SLICE_ORDER, |_, s: &State| slice_order(s)),
            Property::always(POSITION, |_, s: &State| position(s)),
            Property::always(SEQ_ORDER, |_, s: &State| seq_order(s)),
            Property::sometimes("every batch acknowledged", |model: &Self, s: &State| {
                s.acked.iter().all(|a| a.len() == usize::from(model.bound))
            }),
            Property::sometimes("a resent batch is dropped as committed", |_, s: &State| {
                s.duplicate_dropped
            }),
            Property::sometimes("a record carries several batches", |_, s: &State| s.grouped),
            Property::sometimes(
                "every batch acknowledged after a takeover",
                |model: &Self, s: &State| {
                    s.takeovers > 0 && s.acked.iter().all(|a| a.len() == usize::from(model.bound))
                },
            ),
        ]
    }
}

impl Protocol {
    /// Append `record`'s rows to the log, with their positions, and
    /// acknowledge them: the record is accepted.
    fn append(&self, state: &mut State, record: &[Batch]) {
        for &(s, b) in record {
            let seq = if self.mode("stamp-at-staging") {
                let next = &mut state.stager_seq[usize::from(s)];
                *next += 1;
                *next
            } else {
                u8::try_from(state.log.len() + 1).unwrap_or(u8::MAX)
            };
            state.log.push(Committed { batch: (s, b), seq });
            if !self.mode("position-apart") {
                let p = &mut state.positions[usize::from(s)];
                *p = (*p).max(b);
            }
            if !state.known.contains(&(s, b)) {
                state.known.push((s, b));
            }
            if !self.mode("ack-before-accept") && !state.acks.contains(&(s, b)) {
                state.acks.push((s, b));
            }
        }
    }
}
