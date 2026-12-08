// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The one publisher retires idle, ephemeral slices.
//!
//! A stager stages its units of rows in order, each as batch `n` of its
//! current slice. A slice's id is the time the stager opened it, so slice ids
//! rise with time. The stager sends each batch to the publisher and, once per
//! tick, sends again every batch it has no answer for, until the batch's resend
//! deadline (`DEADLINE` ticks after its first send). Messages to and from the
//! publisher arrive in order within a tick, or are lost, or are held back and
//! arrive at any later time; a takeover loses what was in flight to the
//! publisher and its memory. Losses, held messages and takeovers together are
//! bounded by `FAULTS`.
//!
//! The publisher keeps, in the log, a counter per slice (how many of its
//! batches are committed, and the time of the last) and a per-table closed
//! mark. For a batch `n` of slice `s` it answers `expired` when `s` is below
//! the mark; otherwise it acknowledges a batch the counter already covers,
//! commits the next one as a record and acknowledges it once the record is
//! accepted, and drops one whose predecessor is not committed. It retires idle
//! slices: it raises the mark to `T` (no later than `delay` ticks ago) once
//! every slice below `T` it holds a counter for has been idle `delay` ticks
//! since its last commit, and drops those counters in the same record. A stager
//! whose batch is answered `expired` stages its rows again in a new slice.
//!
//! The stager answers each unit by the first answer to its current batch. A tick
//! waits for the messages of this tick that are neither lost nor held, and for
//! the stager's resends, so a batch the faults spare is answered within its
//! tick; `DEADLINE` exceeds `FAULTS`, so one of a batch's sends is spared.
//!
//! The properties are stated over what happened, not over the mark: a batch is
//! committed at most once; an acknowledged batch is committed; no batch commits
//! below the mark in force when it commits; at each batch's resend deadline its
//! stager holds an answer; and an `expired` batch is never committed (so the
//! stager may stage its rows again).
//!
//! Modes: `design` (retirement delay `DEADLINE + 1`), `delay-equals-deadline`
//! (retirement delay `DEADLINE`: idleness counts from the last commit, which is
//! no earlier than any send of a committed batch, so equal suffices). Controls:
//! `expire-without-mark` (counters dropped, no mark raised), `mark-apart`
//! (counters dropped in one record, the mark raised in the next),
//! `deadline-after-retirement` (retirement delay `DEADLINE - 1`),
//! `retire-by-age` (the mark passes a slice by its age alone, not by its
//! idleness since its last commit).

use stateright::{Model, Property};

/// Ticks a stager sends a batch again before it gives up on an answer.
const DEADLINE: u8 = 4;
/// Losses, held messages and takeovers, together.
const FAULTS: u8 = 3;
/// The last tick.
const HORIZON: u8 = 10;

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// Units of rows the stager stages.
    units: usize,
    /// Ticks a slice must be idle before the mark can pass it.
    delay: u8,
}

/// A batch: (slice id, batch number in the slice from 1).
type Batch = (u8, u8);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Answer {
    Acked,
    Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Message {
    Submit(Batch),
    Reply(Batch, Answer),
}

/// A committed batch and the mark in force when its record was accepted.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Committed {
    batch: Batch,
    mark: u8,
}

/// A slice's counter: (slice, committed batches, time of the last commit).
type Counter = (u8, u8, u8);

/// What the stager knows of one unit of rows.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Unit {
    /// The batch the unit is staged as now.
    batch: Option<Batch>,
    /// When that batch was first sent.
    sent_at: u8,
    /// Whether it was sent this tick.
    sent_now: bool,
    answer: Option<Answer>,
    /// Whether the unit was staged again after an `expired`.
    restaged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    now: u8,
    log: Vec<Committed>,
    counters: Vec<Counter>,
    mark: u8,
    /// `mark-apart`: the mark the next record raises; the publisher's memory.
    pending_mark: Option<u8>,
    to_publisher: Vec<Batch>,
    to_stager: Vec<(Batch, Answer)>,
    held: Vec<Message>,
    units: Vec<Unit>,
    /// The stager's current slice and the number of its last batch.
    slice: Option<(u8, u8)>,
    faults: u8,
    /// Witnesses.
    expired_answered: bool,
    duplicate_acked: bool,
    taken_over: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The stager stages unit `u` (again, after an `expired`) and sends it.
    Stage(usize),
    /// The stager sends again every batch it has no answer for, in order.
    Resend,
    /// The publisher receives the oldest submission.
    Deliver,
    /// The stager receives the oldest answer.
    DeliverAnswer,
    /// The oldest submission or answer is lost (`true`: an answer).
    Lose(bool),
    /// The oldest submission or answer is held back (`true`: an answer).
    Hold(bool),
    /// A held message arrives.
    DeliverHeld(usize),
    /// The publisher raises the mark to `T` and drops the counters below it.
    Retire(u8),
    /// `mark-apart`: the record that raises the mark.
    PublishMark,
    /// Another instance takes the lease over.
    TakeOver,
    /// Time passes.
    Tick,
}

const AT_MOST_ONCE: &str = "a batch is committed at most once";
const ACKED_DURABLE: &str = "an acknowledged batch is committed";
const NOT_BELOW_MARK: &str = "no batch commits from a slice below the mark";
const ANSWERED: &str = "every batch has an answer by its resend deadline";
const EXPIRED_TRUE: &str = "an expired batch is never committed";

impl Protocol {
    #[must_use]
    pub fn new(mode: &str, units: usize) -> Self {
        Self {
            mode: mode.into(),
            units,
            delay: match mode {
                "deadline-after-retirement" => DEADLINE - 1,
                "delay-equals-deadline" => DEADLINE,
                _ => DEADLINE + 1,
            },
        }
    }

    fn mode(&self, name: &str) -> bool {
        self.mode == name
    }

    fn committed(state: &State, batch: Batch) -> bool {
        state.log.iter().any(|c| c.batch == batch)
    }

    fn send(state: &mut State, u: usize) {
        let unit = &mut state.units[u];
        unit.sent_now = true;
        if let Some(batch) = unit.batch {
            state.to_publisher.push(batch);
        }
    }

    /// Whether the stager still waits on unit `u`'s answer and may send it.
    fn waiting(state: &State, u: &Unit) -> bool {
        u.batch.is_some() && u.answer.is_none() && state.now < u.sent_at + DEADLINE
    }

    /// The highest mark the publisher may raise now.
    fn retirable(&self, state: &State) -> Option<u8> {
        let limit = state.now.checked_sub(self.delay)?;
        let mut highest = None;
        for t in (state.mark + 1)..=limit {
            let idle = self.mode("retire-by-age")
                || state
                    .counters
                    .iter()
                    .all(|&(s, _, last)| s >= t || last + self.delay <= state.now);
            if !idle {
                break;
            }
            highest = Some(t);
        }
        highest
    }

    /// The publisher receives `batch`.
    fn receive(state: &mut State, batch: Batch) {
        let (slice, n) = batch;
        if slice < state.mark {
            state.to_stager.push((batch, Answer::Expired));
            return;
        }
        let count = state
            .counters
            .iter()
            .find(|c| c.0 == slice)
            .map_or(0, |c| c.1);
        if n <= count {
            state.duplicate_acked = true;
            state.to_stager.push((batch, Answer::Acked));
        } else if n == count + 1 {
            state.log.push(Committed {
                batch,
                mark: state.mark,
            });
            let now = state.now;
            if let Some(c) = state.counters.iter_mut().find(|c| c.0 == slice) {
                *c = (slice, n, now);
            } else {
                state.counters.push((slice, n, now));
                state.counters.sort_unstable();
            }
            state.to_stager.push((batch, Answer::Acked));
        }
    }

    /// The stager receives `answer` for `batch`.
    fn answer(state: &mut State, batch: Batch, answer: Answer) {
        let Some(unit) = state
            .units
            .iter_mut()
            .find(|u| u.batch == Some(batch) && u.answer.is_none())
        else {
            return;
        };
        unit.answer = Some(answer);
        if answer == Answer::Expired {
            state.expired_answered = true;
            if state.slice.is_some_and(|(s, _)| s == batch.0) {
                state.slice = None;
            }
        }
    }
}

fn at_most_once(state: &State) -> bool {
    state
        .log
        .iter()
        .enumerate()
        .all(|(i, c)| !state.log[..i].iter().any(|d| d.batch == c.batch))
}

fn acked_durable(state: &State) -> bool {
    state.units.iter().all(|u| {
        u.answer != Some(Answer::Acked) || u.batch.is_some_and(|b| Protocol::committed(state, b))
    })
}

fn not_below_mark(state: &State) -> bool {
    state.log.iter().all(|c| c.batch.0 >= c.mark)
}

fn answered(state: &State) -> bool {
    state
        .units
        .iter()
        .all(|u| u.batch.is_none() || u.answer.is_some() || state.now < u.sent_at + DEADLINE)
}

fn expired_true(state: &State) -> bool {
    state.units.iter().all(|u| match (u.batch, u.answer) {
        (Some(b), Some(Answer::Expired)) => !Protocol::committed(state, b),
        _ => true,
    })
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            now: 0,
            log: vec![],
            counters: vec![],
            mark: 0,
            pending_mark: None,
            to_publisher: vec![],
            to_stager: vec![],
            held: vec![],
            units: vec![Unit::default(); self.units],
            slice: None,
            faults: 0,
            expired_answered: false,
            duplicate_acked: false,
            taken_over: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        // Units are staged in order; an expired one may be staged again.
        if let Some(u) = state.units.iter().position(|u| u.batch.is_none()) {
            actions.push(Action::Stage(u));
        }
        for (u, unit) in state.units.iter().enumerate() {
            if unit.answer == Some(Answer::Expired) && !unit.restaged {
                actions.push(Action::Stage(u));
            }
        }
        if state
            .units
            .iter()
            .any(|u| Self::waiting(state, u) && !u.sent_now)
        {
            actions.push(Action::Resend);
        }
        if !state.to_publisher.is_empty() {
            actions.push(Action::Deliver);
        }
        if !state.to_stager.is_empty() {
            actions.push(Action::DeliverAnswer);
        }
        if state.faults < FAULTS {
            for answer in [false, true] {
                let pending = if answer {
                    !state.to_stager.is_empty()
                } else {
                    !state.to_publisher.is_empty()
                };
                if pending {
                    actions.push(Action::Lose(answer));
                    actions.push(Action::Hold(answer));
                }
            }
            actions.push(Action::TakeOver);
        }
        for i in 0..state.held.len() {
            actions.push(Action::DeliverHeld(i));
        }
        if state.pending_mark.is_none()
            && let Some(highest) = self.retirable(state)
        {
            for t in (state.mark + 1)..=highest {
                actions.push(Action::Retire(t));
            }
        }
        if state.pending_mark.is_some() {
            actions.push(Action::PublishMark);
        }
        // A tick waits for this tick's messages and resends.
        if state.now < HORIZON
            && state.to_publisher.is_empty()
            && state.to_stager.is_empty()
            && state
                .units
                .iter()
                .all(|u| !Self::waiting(state, u) || u.sent_now)
        {
            actions.push(Action::Tick);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Stage(u) => {
                let (slice, n) = state.slice.map_or((state.now, 1), |(s, n)| (s, n + 1));
                state.slice = Some((slice, n));
                let unit = &mut state.units[u];
                unit.restaged |= unit.batch.is_some();
                unit.batch = Some((slice, n));
                unit.sent_at = state.now;
                unit.answer = None;
                Self::send(&mut state, u);
            }
            Action::Resend => {
                let mut waiting: Vec<(Batch, usize)> = state
                    .units
                    .iter()
                    .enumerate()
                    .filter(|(_, u)| Self::waiting(&state, u) && !u.sent_now)
                    .filter_map(|(i, u)| u.batch.map(|b| (b, i)))
                    .collect();
                waiting.sort_unstable();
                for (_, u) in waiting {
                    Self::send(&mut state, u);
                }
            }
            Action::Deliver => {
                let batch = state.to_publisher.remove(0);
                Self::receive(&mut state, batch);
            }
            Action::DeliverAnswer => {
                let (batch, answer) = state.to_stager.remove(0);
                Self::answer(&mut state, batch, answer);
            }
            Action::Lose(answer) => {
                state.faults += 1;
                if answer {
                    state.to_stager.remove(0);
                } else {
                    state.to_publisher.remove(0);
                }
            }
            Action::Hold(answer) => {
                state.faults += 1;
                let message = if answer {
                    let (b, a) = state.to_stager.remove(0);
                    Message::Reply(b, a)
                } else {
                    Message::Submit(state.to_publisher.remove(0))
                };
                state.held.push(message);
                state.held.sort_unstable();
            }
            Action::DeliverHeld(i) => match state.held.remove(i) {
                Message::Submit(batch) => Self::receive(&mut state, batch),
                Message::Reply(batch, answer) => Self::answer(&mut state, batch, answer),
            },
            Action::Retire(t) => {
                if self.mode("mark-apart") {
                    state.pending_mark = Some(t);
                } else if !self.mode("expire-without-mark") {
                    state.mark = t;
                }
                state.counters.retain(|c| c.0 >= t);
            }
            Action::PublishMark => {
                if let Some(t) = state.pending_mark.take() {
                    state.mark = t;
                    state.counters.retain(|c| c.0 >= t);
                }
            }
            Action::TakeOver => {
                state.faults += 1;
                state.taken_over = true;
                state.to_publisher.clear();
                state.pending_mark = None;
            }
            Action::Tick => {
                state.now += 1;
                for unit in &mut state.units {
                    unit.sent_now = false;
                }
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(AT_MOST_ONCE, |_, s: &State| at_most_once(s)),
            Property::always(ACKED_DURABLE, |_, s: &State| acked_durable(s)),
            Property::always(NOT_BELOW_MARK, |_, s: &State| not_below_mark(s)),
            Property::always(ANSWERED, |_, s: &State| answered(s)),
            Property::always(EXPIRED_TRUE, |_, s: &State| expired_true(s)),
            Property::sometimes(
                "a batch from a closed slice is answered expired",
                |_, s: &State| s.expired_answered,
            ),
            Property::sometimes(
                "an expired unit is acknowledged from a new slice",
                |_, s: &State| {
                    s.units
                        .iter()
                        .any(|u| u.restaged && u.answer == Some(Answer::Acked))
                },
            ),
            Property::sometimes(
                "a resent batch is acknowledged from its slice's counter",
                |_, s: &State| s.duplicate_acked,
            ),
            Property::sometimes(
                "every unit acknowledged after a retirement and a takeover",
                |_, s: &State| {
                    s.mark > 0
                        && s.taken_over
                        && s.units.iter().all(|u| u.answer == Some(Answer::Acked))
                },
            ),
        ]
    }
}
