// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! The one publisher retires idle, ephemeral slices: idle by its own clock,
//! marked in the store's.
//!
//! A stager stages its units of rows in order, each as batch `n` of its
//! current slice, and the batch carries a stamp: a store time no later than
//! its files were written, the store's time on the log head as the stager
//! last read it, up to `FLOOR_LAG` ticks stale. The stamp is taken once and
//! every copy of the batch carries it. Every clock here runs at one rate
//! (`now`); the store's time is compared only with the store's. The stager sends each
//! batch to the publisher and, once per tick, sends again every batch it has
//! no answer for, until the batch's resend deadline (`DEADLINE` ticks after
//! its first send). Messages to and from the publisher arrive in order within
//! a tick, or are lost, or are held back and arrive at any later time; a
//! takeover loses what was in flight to the publisher and its memory. Losses,
//! held messages and takeovers together are bounded by `FAULTS`.
//!
//! The publisher keeps, in the log, a counter per slice (how many of its
//! batches are committed, and the latest stamp among them) and
//! a per-table mark; in its memory, when it last committed a batch of each
//! slice, by its own clock (a slice it has not committed since it took over
//! counts from the takeover). For a batch `n` of slice `s` it acknowledges a
//! batch the counter already covers and drops one whose predecessor is not
//! committed; otherwise it answers `expired` when the batch's stamp is
//! before the mark, and commits it as a record, acknowledged once the record
//! is accepted, when it is not. It retires the slices it has not
//! committed for `delay` ticks: it drops their counters and raises the mark
//! past the latest file time they hold, in the same record. A stager whose
//! batch is answered `expired` stages its rows again in a new slice, and so
//! does one whose slice has had nothing staged for `ROLL` ticks, so it never
//! sends a batch of a slice the publisher may have retired.
//!
//! The stager answers each unit by the first answer to its current batch. A tick
//! waits for the messages of this tick that are neither lost nor held, and for
//! the stager's resends, so a batch the faults spare is answered within its
//! tick; `DEADLINE` exceeds `FAULTS`, so one of a batch's sends is spared.
//!
//! The properties are stated over what happened, not over the mark: a batch is
//! committed at most once; an acknowledged batch is committed; no batch whose
//! files were written before the mark in force commits; at each batch's resend
//! deadline its stager holds an answer; and an `expired` batch is never
//! committed (so the stager may stage its rows again).
//!
//! Modes: `design` (retirement delay `DEADLINE + FLOOR_LAG`: the delay
//! covers the resend deadline and the stamp's lag), `any-stamp` (a batch may
//! carry any stamp, even one later than its files: no batch commits twice,
//! and none below the mark, whatever its stamp, as the stamp is fixed at
//! staging and the mark is compared with it; a stamp far behind may have a
//! committed batch answered `expired`, so the properties on expiry are not
//! checked there; two units).
//! Controls: `delay-equals-deadline` (retirement delay `DEADLINE`, no margin
//! for the stamp's lag: a batch committed in a fresh slice, stamped a tick
//! early, is answered `expired` once an older slice retires, and its rows
//! are staged again), `stamp-at-arrival` (the publisher stamps each copy as it
//! arrives: a copy held back past a retirement commits a second time),
//! `stale-floor` (a stamp may trail by the retirement delay: a batch staged
//! after a slice's last batch is expired), `counter-overwrites` (a slice's
//! counter keeps its last batch's stamp, not its latest: a batch stamped
//! later than its successor commits again after a retirement),
//! `expire-without-mark` (counters
//! dropped, no mark raised), `mark-apart` (counters dropped in one record, the
//! mark raised in the next), `deadline-after-retirement` (retirement delay
//! `DEADLINE - 2`, short enough that a slice is retired while a batch of it is
//! still being sent), `no-roll` (the stager keeps a slice however long it has
//! been idle).

use stateright::{Model, Property};

/// Ticks a stager sends a batch again before it gives up on an answer.
const DEADLINE: u8 = 4;
/// Losses, held messages and takeovers, together.
const FAULTS: u8 = 3;
/// The last tick.
const HORIZON: u8 = 10;
/// Ticks a batch's stamp may trail when it was staged: how stale the
/// writer's last read of its log head's store time may be.
const FLOOR_LAG: u8 = 1;

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// Units of rows the stager stages.
    units: usize,
    /// Ticks a slice must be idle before the mark can pass it.
    delay: u8,
    /// Ticks a stager's slice may go without a batch staged before the
    /// stager opens a new one: short enough that a batch it stages commits,
    /// or is answered, before the publisher may retire the slice.
    roll: u8,
}

/// A batch: (slice, batch number in the slice from 1, its stamp, when it was
/// staged). The stamp is a store time no later than when its files were
/// written, taken once when the batch is staged and carried by every copy:
/// the store's time on the writer's log head as last read, at most
/// [`FLOOR_LAG`] ticks behind (`stale-floor`: up to the retirement delay).
/// When it was staged is the model's own record, which no actor reads.
type Batch = (u8, u8, u8, u8);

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

/// A slice's counter: (slice, committed batches, the latest stamp of its
/// committed batches: it only advances).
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
#[expect(
    clippy::struct_excessive_bools,
    reason = "the witnesses of the model's sometimes-properties, one flag each"
)]
pub struct State {
    now: u8,
    log: Vec<Committed>,
    counters: Vec<Counter>,
    mark: u8,
    /// When the publisher last committed a batch of each slice, by its own
    /// clock; its memory.
    touched: Vec<(u8, u8)>,
    /// When the publisher took over; its memory.
    since: u8,
    /// `mark-apart`: the mark the next record raises; the publisher's memory.
    pending_mark: Option<u8>,
    to_publisher: Vec<Batch>,
    to_stager: Vec<(Batch, Answer)>,
    held: Vec<Message>,
    units: Vec<Unit>,
    /// The stager's current slice, the number of its last batch, and when
    /// that batch was staged.
    slice: Option<(u8, u8, u8)>,
    /// The id the stager's next slice takes.
    next_slice: u8,
    faults: u8,
    /// Witnesses.
    refused: bool,
    duplicate_acked: bool,
    taken_over: bool,
    retired: bool,
    /// When the latest-staged committed batch of any retired slice was
    /// staged; the model's own record, for [`FRESH_NOT_EXPIRED`].
    retired_through: Option<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The stager stages unit `u` (again, after an `expired`) with the stamp
    /// given, and sends it.
    Stage(usize, u8),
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
    /// The publisher drops the counters of the slices it has not committed
    /// for `delay` ticks and raises the mark past their files.
    Retire,
    /// `mark-apart`: the record that raises the mark.
    PublishMark,
    /// Another instance takes the lease over.
    TakeOver,
    /// Time passes.
    Tick,
}

const AT_MOST_ONCE: &str = "a batch is committed at most once";
const ACKED_DURABLE: &str = "an acknowledged batch is committed";
const NOT_BELOW_MARK: &str = "no batch written before the mark commits";
const ANSWERED: &str = "every batch has an answer by its resend deadline";
const EXPIRED_TRUE: &str = "an expired batch is never committed";
const FRESH_NOT_EXPIRED: &str = "only a batch staged no later than a retired slice's last batch, give or take the stamp's lag, is expired";

impl Protocol {
    #[must_use]
    pub fn new(mode: &str, units: usize) -> Self {
        let delay = match mode {
            "deadline-after-retirement" => DEADLINE - 2,
            "delay-equals-deadline" => DEADLINE,
            _ => DEADLINE + FLOOR_LAG,
        };
        Self {
            mode: mode.into(),
            units,
            delay,
            roll: (delay + 1).saturating_sub(DEADLINE).max(1),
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

    /// The slices the publisher has not committed for `delay` ticks, by its
    /// own clock.
    fn idle(&self, state: &State) -> Vec<u8> {
        state
            .counters
            .iter()
            .map(|c| c.0)
            .filter(|slice| {
                let last = state
                    .touched
                    .iter()
                    .find(|t| t.0 == *slice)
                    .map_or(state.since, |t| t.1.max(state.since));
                state.now >= last + self.delay
            })
            .collect()
    }

    /// The publisher receives `batch`.
    fn receive(&self, state: &mut State, batch: Batch) {
        let (slice, n, stamp, _) = batch;
        // `stamp-at-arrival`: the publisher reads the batch's time when it
        // arrives, so a late copy is not stamped as the batch was.
        let written = if self.mode("stamp-at-arrival") {
            state.now
        } else {
            stamp
        };
        // As the publisher does: a batch its slice's counter covers is
        // answered from the counter, one out of order is dropped, and only
        // then is the batch's time compared with the mark.
        let count = state
            .counters
            .iter()
            .find(|c| c.0 == slice)
            .map_or(0, |c| c.1);
        if n <= count {
            state.duplicate_acked = true;
            state.to_stager.push((batch, Answer::Acked));
            return;
        }
        if n != count + 1 {
            return;
        }
        if written < state.mark {
            state.refused = true;
            state.to_stager.push((batch, Answer::Expired));
            return;
        }
        {
            state.log.push(Committed {
                batch,
                mark: state.mark,
            });
            if let Some(c) = state.counters.iter_mut().find(|c| c.0 == slice) {
                // The counter only advances: a later batch's stamp may be
                // earlier than its predecessor's. `counter-overwrites` keeps
                // the last batch's stamp instead.
                let time = if self.mode("counter-overwrites") {
                    written
                } else {
                    c.2.max(written)
                };
                *c = (slice, n, time);
            } else {
                state.counters.push((slice, n, written));
                state.counters.sort_unstable();
            }
            let now = state.now;
            if let Some(t) = state.touched.iter_mut().find(|t| t.0 == slice) {
                t.1 = now;
            } else {
                state.touched.push((slice, now));
                state.touched.sort_unstable();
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
        if answer == Answer::Expired && state.slice.is_some_and(|(s, _, _)| s == batch.0) {
            state.slice = None;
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
    state.log.iter().all(|c| c.batch.2 >= c.mark)
}

fn answered(state: &State) -> bool {
    state
        .units
        .iter()
        .all(|u| u.batch.is_none() || u.answer.is_some() || state.now < u.sent_at + DEADLINE)
}

fn fresh_not_expired(state: &State) -> bool {
    state.units.iter().all(|u| {
        u.answer != Some(Answer::Expired)
            || state
                .retired_through
                .is_some_and(|through| u.sent_at <= through + FLOOR_LAG)
    })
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
            touched: vec![],
            since: 0,
            pending_mark: None,
            to_publisher: vec![],
            to_stager: vec![],
            held: vec![],
            units: vec![Unit::default(); self.units],
            slice: None,
            next_slice: 0,
            faults: 0,
            refused: false,
            duplicate_acked: false,
            taken_over: false,
            retired: false,
            retired_through: None,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        // Units are staged in order; an expired one may be staged again. A
        // stamp trails the stage by up to the lag (`stale-floor`: up to the
        // retirement delay; `any-stamp`: any time up to a tick ahead).
        let now = state.now;
        let stamps: Vec<u8> = if self.mode("any-stamp") {
            // The extremes of every stamp up to a tick ahead, and those
            // between.
            let mut stamps = vec![0, now.saturating_sub(1), now, now + 1];
            stamps.dedup();
            stamps
        } else {
            let lag = if self.mode("stale-floor") {
                self.delay
            } else {
                FLOOR_LAG
            };
            let mut stamps = vec![now.saturating_sub(lag), now];
            stamps.dedup();
            stamps
        };
        let offer = |u: usize, actions: &mut Vec<Action>| {
            for &stamp in &stamps {
                if !actions.contains(&Action::Stage(u, stamp)) {
                    actions.push(Action::Stage(u, stamp));
                }
            }
        };
        if let Some(u) = state.units.iter().position(|u| u.batch.is_none()) {
            offer(u, actions);
        }
        for (u, unit) in state.units.iter().enumerate() {
            if unit.answer == Some(Answer::Expired) && !unit.restaged {
                offer(u, actions);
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
        if state.pending_mark.is_none() && !self.idle(state).is_empty() {
            actions.push(Action::Retire);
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
            Action::Stage(u, stamp) => {
                let now = state.now;
                let current = state
                    .slice
                    .filter(|&(_, _, staged)| self.mode("no-roll") || now < staged + self.roll);
                let (slice, n) = if let Some((s, n, _)) = current {
                    (s, n + 1)
                } else {
                    let s = state.next_slice;
                    state.next_slice += 1;
                    (s, 1)
                };
                state.slice = Some((slice, n, now));
                let unit = &mut state.units[u];
                unit.restaged |= unit.batch.is_some();
                unit.batch = Some((slice, n, stamp, now));
                unit.sent_at = now;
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
                self.receive(&mut state, batch);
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
                Message::Submit(batch) => self.receive(&mut state, batch),
                Message::Reply(batch, answer) => Self::answer(&mut state, batch, answer),
            },
            Action::Retire => {
                state.retired = true;
                let idle = self.idle(&state);
                let through = state
                    .log
                    .iter()
                    .filter(|c| idle.contains(&c.batch.0))
                    .map(|c| c.batch.3)
                    .max();
                state.retired_through = state.retired_through.max(through);
                let past = state
                    .counters
                    .iter()
                    .filter(|c| idle.contains(&c.0))
                    .map(|c| c.2 + 1)
                    .fold(state.mark, u8::max);
                if self.mode("mark-apart") {
                    state.pending_mark = Some(past);
                } else if !self.mode("expire-without-mark") {
                    state.mark = past;
                }
                state.counters.retain(|c| !idle.contains(&c.0));
                state.touched.retain(|t| !idle.contains(&t.0));
            }
            Action::PublishMark => {
                if let Some(t) = state.pending_mark.take() {
                    state.mark = t;
                }
            }
            Action::TakeOver => {
                state.faults += 1;
                state.taken_over = true;
                state.to_publisher.clear();
                state.pending_mark = None;
                state.touched.clear();
                state.since = state.now;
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
            // `any-stamp`: a stamp far behind may have a committed batch
            // answered `expired` (`delay-equals-deadline` shows the same for
            // a tick's lag); only the properties a stamp's value could break
            // are checked there.
            Property::always(EXPIRED_TRUE, |m: &Self, s: &State| {
                m.mode("any-stamp") || expired_true(s)
            }),
            // `any-stamp`: a stamp far behind is expected to expire fresh
            // batches.
            Property::always(FRESH_NOT_EXPIRED, |m: &Self, s: &State| {
                m.mode("any-stamp") || fresh_not_expired(s)
            }),
            Property::sometimes(
                "a batch written before the mark is refused",
                |_, s: &State| s.refused,
            ),
            Property::sometimes(
                "a resent batch is acknowledged from its slice's counter",
                |_, s: &State| s.duplicate_acked,
            ),
            Property::sometimes(
                "a slice's counter is dropped by a retirement",
                |_, s: &State| {
                    s.retired
                        && s.log
                            .iter()
                            .any(|c| !s.counters.iter().any(|k| k.0 == c.batch.0))
                },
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
