// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! An UPDATE of a dataset without an upsert key, on the instance that writes
//! it. The UPDATE removes the rows it matches and adds their new versions; the
//! table holds row `a`, and the UPDATE turns it into `b`, which its WHERE clause
//! still matches (as `SET v = v + 1` does): applied twice, the UPDATE changes the
//! row twice.
//!
//! The UPDATE holds both changes back and hands them to the log as one record
//! (a publication of the head conditional on the revision the UPDATE read); queries of the table on this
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
//! Maintenance beside the UPDATE (a compaction, a change stream's checkpoint)
//! commits records that keep the rows and move the table's revision. The
//! UPDATE reads the revision when it stages, and its record is refused, with
//! nothing applied, if the revision moved: the refused attempt's holds
//! release (or one leaks, which marks the outcome unknown) and, unless the
//! outcome is unknown, the UPDATE runs again from the table as this instance
//! sees it, up to three attempts. An attempt that matches no row commits a
//! record that changes nothing. Each attempt's removal and addition also check
//! the outcome before they stage: an attempt over an unknown outcome fails
//! with nothing written.
//!
//! Modes: `held` is the design. `two-commits` commits the removal and the
//! addition as two records, as a keyless UPDATE did before; it must tear the
//! head. `no-mark-after-hand-over` skips the mark whenever every hold was
//! released, even after the record reached the log; `no-mark-for-holds` skips
//! it whenever the record never reached the log, even with a hold that was not
//! released (a hold the cancellation leaked). Each must serve a query an
//! answer the head does not hold. `retry-after-lost-answer` runs the UPDATE
//! again after its answer was lost, and `retry-after-leaked-hold` after a
//! refusal that leaked a hold; both skip the retry's outcome check and the
//! attempt's own. After a lost answer the retry, once the table has reloaded the
//! landed record, reads a revision that includes it, still matches the row,
//! and applies the UPDATE again: the publication's condition fences only the
//! earlier attempt's own copies, so the outcome checks are what keep the
//! UPDATE from applying twice. After a leaked hold the retry reads a table
//! missing the matched row and must report success without applying the
//! UPDATE.
//!
//! A successful head commit and publication to the writer's live table are
//! separate events. The detached publisher remains admitted if its caller is
//! cancelled; an opening replacement closes admission and waits until the
//! publisher finishes, or marks the old view unknown and drops its fences.
//! The `no-publisher-admission` control lets the replacement open during that
//! gap and must violate the handover property.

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
    /// An UPDATE that matched no row: changes nothing.
    Unmatched,
    /// Maintenance: keeps the rows and moves the revision.
    Maintain,
}

/// Attempts an UPDATE makes before it reports the conflict.
const ATTEMPTS: u8 = 3;
/// Maintenance records that can commit in one run.
const MAINTENANCE: u8 = 3;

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
    /// The head committed the UPDATE; the writer has not published its rows.
    CommittedUnpublished,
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
    /// A hold of the current attempt is taken: queries outside the UPDATE are
    /// not served from it.
    hold: bool,
    /// A hold was never released: it hides `a` from every read of this
    /// instance, the UPDATE's own included, until the table reloads.
    leaked: bool,
    /// The log's length this instance has seen: what it read last, or
    /// committed itself with a known answer. A record that landed without an
    /// answer is not in it until a reload.
    known: usize,
    /// The log's length (the table's revision) the attempt read when it
    /// staged; its record is published only if the log still has this length.
    base: usize,
    /// The record the current attempt commits.
    pending: Record,
    /// Attempts started.
    attempts: u8,
    /// Maintenance records committed.
    maintained: u8,
    /// The UPDATE's requests still on their way to the store, each with the
    /// record it carries and the log length it is conditional on. Only the
    /// retry controls leave more than one.
    in_flight: Vec<(Record, usize)>,
    /// What the table published to queries on this instance.
    published: Rows,
    /// The outcome is marked unknown: queries are refused until a reload.
    marked: bool,
    /// The detached publisher keeps the writer's admission until it finishes.
    publisher_admitted: bool,
    /// The UPDATE caller keeps its own admission until it finishes or disconnects.
    caller_admitted: bool,
    /// A replacement has closed the old provider's admission and waits.
    takeover_waiting: bool,
    /// The replacement finished opening over the same pins.
    replacement_open: bool,
    /// The client disconnected after the head commit.
    client_cancelled: bool,
    /// Witnesses.
    cancelled_without_reload: bool,
    reloaded: bool,
    applied: bool,
    retried: bool,
    conflict: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The UPDATE uploads its data and takes its holds (or, over an unknown
    /// outcome, fails before it writes).
    Stage,
    /// `two-commits`: the removal's own record commits.
    CommitRemoval,
    /// The UPDATE hands its record (in `two-commits`, the addition's) to the
    /// log.
    HandOver,
    /// The log accepts the record and answers; the UPDATE has committed.
    Accept,
    /// The detached task publishes the committed rows to the live table.
    Publish,
    /// The detached task stops before publishing and marks the view unknown.
    PublisherDropped,
    /// The client disconnects after the head commit; publication continues.
    CancelCommitted,
    /// An opening provider closes the old provider's write admission.
    BeginTakeover,
    /// The replacement finishes opening after admitted writes drain.
    OpenReplacement,
    /// The record lands and the answer is lost.
    LostLanded,
    /// The answer is lost before the record lands; a copy is in flight.
    LostInFlight,
    /// The in-flight copy at this index lands.
    Deliver(usize),
    /// The in-flight copy at this index is dropped (or fenced).
    Drop(usize),
    /// The UPDATE is cancelled; its holds release.
    Cancel,
    /// The UPDATE is cancelled and a hold leaks: it is never released.
    CancelLeakingHold,
    /// The table reloads from the head.
    Reload,
    /// Maintenance commits a record that keeps the rows.
    Maintain,
    /// The record is refused, unapplied, because the revision moved; the
    /// attempt's holds release.
    Refuse,
    /// As `Refuse`, and a hold leaks.
    RefuseLeakingHold,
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
    fn models_publication_handover(&self) -> bool {
        self.mode("held") || self.mode("no-publisher-admission")
    }
    /// Whether the mode runs an attempt over an unknown outcome.
    fn retries_past_unknown(&self) -> bool {
        self.mode("retry-after-lost-answer") || self.mode("retry-after-leaked-hold")
    }
    /// The UPDATE ended without a known outcome: mark it unless the mode's
    /// rule says nothing it did is visible.
    fn end_unknown(&self, state: &mut State) {
        state.stage = Stage::Done;
        if self.skips_mark(state) {
            state.cancelled_without_reload = true;
        } else {
            state.marked = true;
        }
    }
    /// Whether the mode's rule leaves the outcome unmarked.
    fn skips_mark(&self, state: &State) -> bool {
        if self.mode("no-mark-after-hand-over") {
            !state.leaked
        } else if self.mode("no-mark-for-holds") {
            !state.reached_log
        } else {
            !state.reached_log && !state.leaked
        }
    }
}

/// After an attempt that did not apply: run another if `retry_allowed` and
/// attempts are left, else end.
fn after_failed_attempt(state: &mut State, retry_allowed: bool) {
    if retry_allowed && state.attempts < ATTEMPTS {
        state.stage = Stage::Idle;
        state.retried = true;
    } else {
        state.stage = Stage::Done;
    }
}

/// The rows the head holds.
fn head(log: &[Record]) -> Rows {
    log.iter().fold(BEFORE, |(a, b), record| match record {
        Record::Remove => (false, b),
        Record::Add => (a, true),
        Record::Update => AFTER,
        Record::Unmatched | Record::Maintain => (a, b),
    })
}

/// How many records of the log applied the UPDATE.
fn updates(log: &[Record]) -> usize {
    log.iter()
        .filter(|record| **record == Record::Update)
        .count()
}

/// What a query of the table on this instance answers outside the UPDATE:
/// `None` while it is refused.
fn served(state: &State) -> Option<Rows> {
    if state.marked {
        return None;
    }
    let (a, b) = state.published;
    Some((a && !state.leaked, b))
}

const NEVER_TORN: &str = "the head holds the rows before or after the UPDATE";
const SERVES_THE_HEAD: &str = "a query served after the UPDATE answers the head";
const NEVER_TWICE: &str = "the UPDATE applies at most once";
const APPLIED_ONCE: &str = "an UPDATE that reports success applied once";
const HANDOVER_WAITS: &str = "a replacement waits for committed UPDATE publication";

fn never_torn(state: &State) -> bool {
    let rows = head(&state.log);
    rows == BEFORE || rows == AFTER
}

fn never_twice(state: &State) -> bool {
    updates(&state.log) <= 1
}

fn applied_once(state: &State) -> bool {
    // `two-commits` applies by its removal and addition, not by `Update`.
    !state.applied || state.pending == Record::Add || updates(&state.log) == 1
}

fn serves_the_head(state: &State) -> bool {
    // A query is checked once the UPDATE has ended and nothing is in flight;
    // while it runs, queries answer what was published, which the head still
    // holds until the record lands.
    if state.stage != Stage::Done || !state.in_flight.is_empty() {
        return true;
    }
    served(state).is_none_or(|rows| rows == head(&state.log))
}

fn handover_waits(state: &State) -> bool {
    !(state.replacement_open && state.stage == Stage::CommittedUnpublished)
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
            leaked: false,
            known: 0,
            base: 0,
            pending: Record::Update,
            attempts: 0,
            maintained: 0,
            in_flight: Vec::new(),
            published: BEFORE,
            marked: false,
            publisher_admitted: false,
            caller_admitted: false,
            takeover_waiting: false,
            replacement_open: false,
            client_cancelled: false,
            cancelled_without_reload: false,
            reloaded: false,
            applied: false,
            retried: false,
            conflict: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        match state.stage {
            Stage::Idle => actions.push(Action::Stage),
            Stage::Staged => {
                if self.two_commits() {
                    actions.push(Action::CommitRemoval);
                } else if state.log.len() == state.base {
                    actions.push(Action::HandOver);
                } else {
                    actions.extend([Action::Refuse, Action::RefuseLeakingHold]);
                }
                actions.extend([Action::Cancel, Action::CancelLeakingHold]);
            }
            Stage::Removed => {
                actions.extend([Action::HandOver, Action::Cancel, Action::CancelLeakingHold]);
            }
            Stage::HandedOver => {
                // The publication is conditional on the revision the attempt
                // read: a log that moved refuses it, with nothing applied.
                if state.log.len() == state.base {
                    actions.extend([Action::Accept, Action::LostLanded]);
                } else {
                    actions.extend([Action::Refuse, Action::RefuseLeakingHold]);
                }
                actions.extend([
                    Action::LostInFlight,
                    Action::Cancel,
                    Action::CancelLeakingHold,
                ]);
            }
            Stage::CommittedUnpublished => {
                actions.extend([Action::Publish, Action::PublisherDropped]);
                if !state.client_cancelled {
                    actions.push(Action::CancelCommitted);
                }
                if !state.takeover_waiting {
                    actions.push(Action::BeginTakeover);
                }
            }
            Stage::Done => {}
        }
        if state.takeover_waiting
            && !state.caller_admitted
            && !state.publisher_admitted
            && !state.replacement_open
        {
            actions.push(Action::OpenReplacement);
        }
        for i in 0..state.in_flight.len() {
            actions.extend([Action::Deliver(i), Action::Drop(i)]);
        }
        if state.marked && state.in_flight.is_empty() {
            actions.push(Action::Reload);
        }
        // Maintenance commits on this instance, conditional on the log it has
        // seen.
        if state.maintained < MAINTENANCE
            && state.stage != Stage::Done
            && state.log.len() == state.known
        {
            actions.push(Action::Maintain);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        let record = state.pending;
        match action {
            Action::Stage => {
                // The removal and the addition check the outcome before they
                // stage; the retry controls skip that check as well.
                if state.marked && !self.retries_past_unknown() {
                    state.attempts += 1;
                    state.stage = Stage::Done;
                    return Some(state);
                }
                state.stage = Stage::Staged;
                state.caller_admitted = self.models_publication_handover();
                state.hold = true;
                state.attempts += 1;
                // The attempt reads the table as this instance sees it.
                state.base = state.known;
                // The row matches before the UPDATE (`a`) and after it (`b`); a
                // leaked hold hides it from the attempt.
                let sees_row = (state.published.0 || state.published.1) && !state.leaked;
                state.pending = if self.two_commits() {
                    Record::Add
                } else if sees_row {
                    Record::Update
                } else {
                    Record::Unmatched
                };
            }
            Action::Maintain => {
                state.log.push(Record::Maintain);
                state.known = state.log.len();
                state.maintained += 1;
            }
            Action::Refuse | Action::RefuseLeakingHold => {
                // Nothing applied; the attempt's holds release, or one leaks.
                state.reached_log = false;
                state.hold = false;
                state.caller_admitted = false;
                if action == Action::RefuseLeakingHold {
                    state.leaked = true;
                }
                // A dropped attempt that leaked a hold marks the outcome
                // unknown, and the UPDATE stops.
                if !self.skips_mark(&state) {
                    state.marked = true;
                }
                let retry = !state.marked || self.mode("retry-after-leaked-hold");
                after_failed_attempt(&mut state, retry);
                if state.stage == Stage::Done {
                    state.conflict = true;
                }
            }
            Action::CommitRemoval => {
                // Its own record, acknowledged; the removal is published.
                state.log.push(Record::Remove);
                state.known = state.log.len();
                state.published = head(&state.log);
                state.stage = Stage::Removed;
            }
            Action::HandOver => {
                state.reached_log = true;
                state.stage = Stage::HandedOver;
            }
            Action::Accept => {
                state.log.push(record);
                state.known = state.log.len();
                state.hold = false;
                if self.models_publication_handover() {
                    state.stage = Stage::CommittedUnpublished;
                    state.publisher_admitted = !self.mode("no-publisher-admission");
                } else {
                    state.published = head(&state.log);
                    state.stage = Stage::Done;
                    state.applied = true;
                }
            }
            Action::Publish => {
                state.published = head(&state.log);
                state.caller_admitted = false;
                state.publisher_admitted = false;
                state.stage = Stage::Done;
                state.applied = true;
            }
            Action::PublisherDropped => {
                state.marked = true;
                state.caller_admitted = false;
                state.publisher_admitted = false;
                state.stage = Stage::Done;
            }
            Action::CancelCommitted => {
                state.client_cancelled = true;
                state.caller_admitted = false;
            }
            Action::BeginTakeover => {
                state.takeover_waiting = true;
            }
            Action::OpenReplacement => {
                state.replacement_open = true;
            }
            Action::LostLanded => {
                state.log.push(record);
                state.hold = false;
                state.caller_admitted = false;
                self.end_unknown(&mut state);
                if self.mode("retry-after-lost-answer") {
                    after_failed_attempt(&mut state, true);
                }
            }
            Action::LostInFlight => {
                state.in_flight.push((record, state.base));
                state.hold = false;
                state.caller_admitted = false;
                self.end_unknown(&mut state);
                if self.mode("retry-after-lost-answer") {
                    after_failed_attempt(&mut state, true);
                }
            }
            Action::Cancel | Action::CancelLeakingHold => {
                // A cancellation after the hand-over may leave the request in
                // flight; it lands or is dropped later.
                if state.stage == Stage::HandedOver {
                    state.in_flight.push((record, state.base));
                }
                state.hold = false;
                state.caller_admitted = false;
                if action == Action::CancelLeakingHold {
                    state.leaked = true;
                }
                self.end_unknown(&mut state);
            }
            Action::Deliver(i) => {
                // The copy lands only if the log still has the length it is
                // conditional on; otherwise its condition fails.
                let (landed, condition) = state.in_flight.remove(i);
                if state.log.len() == condition {
                    state.log.push(landed);
                }
            }
            Action::Drop(i) => {
                state.in_flight.remove(i);
            }
            Action::Reload => {
                state.published = head(&state.log);
                state.known = state.log.len();
                state.leaked = false;
                state.marked = false;
                state.reloaded = true;
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(NEVER_TORN, |_, s: &State| never_torn(s)),
            Property::always(SERVES_THE_HEAD, |_, s: &State| serves_the_head(s)),
            Property::always(NEVER_TWICE, |_, s: &State| never_twice(s)),
            Property::always(APPLIED_ONCE, |_, s: &State| applied_once(s)),
            Property::always(HANDOVER_WAITS, |_, s: &State| handover_waits(s)),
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
            Property::sometimes(
                "a refused UPDATE applies on a later attempt",
                |_, s: &State| s.retried && s.applied,
            ),
            Property::sometimes(
                "an UPDATE refused on every attempt ends with the table unchanged",
                |_, s: &State| {
                    s.conflict && s.attempts == ATTEMPTS && !s.marked && head(&s.log) == BEFORE
                },
            ),
        ];
        if self.models_publication_handover() {
            properties.push(Property::sometimes(
                "a cancelled committed UPDATE publishes before replacement opens",
                |_, s: &State| {
                    s.client_cancelled && s.takeover_waiting && s.replacement_open && s.applied
                },
            ));
        }
        properties
    }
}
