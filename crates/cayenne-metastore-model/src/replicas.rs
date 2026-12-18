// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Regional read-only replicas: readers in a replica location never write.
//!
//! Writers commit only to the source location. A one-way replication process
//! copies objects and head versions to the replica asynchronously, one at a
//! time, in any order; source deletes are not replicated. A replica reader
//! adopts a replicated head only if it is newer than the one it holds and every
//! object it newly references is present in the replica, confirms freshness
//! with a conditional GET on the source head (timed from when the request was
//! sent), starts a query from a head confirmed within `S`, and reads objects
//! from the replica only. The source GC follows the retention family: a
//! removed object is deleted `T` after its removal, and a never-committed
//! upload once the head's store time is `T_O` past it, after which the writer
//! can no longer commit it. The replica GC deletes a copy `T` after the
//! replicated records show it removed, and a copy no replicated record
//! mentions only once the source no longer has it. Every object has a fresh
//! name and is never referenced again after its removal.
//! The replicated-copy mode shares the source and delivery machinery. It
//! follows the copy's log and checks one target at a time without a source GET
//! or a replica collector.
use stateright::{Model, Property};

const N: usize = 2;
/// Head versions, including the initial empty head.
const V: usize = 5;
/// Reader retention.
const T: u8 = 3;
/// Reader staleness bound: a query starts from a head confirmed this recently.
const S: u8 = 1;
/// Age at which an unreferenced upload may be collected.
const T_O: u8 = 4;
const HORIZON: u8 = 8;
const COPY_LAST: u8 = 3;
const COPY_ALL_VERSIONS: u8 = (1 << (COPY_LAST + 1)) - 1;
pub(crate) const COPY_ADOPTION: &str = "an adopted state has all newly referenced objects";
pub(crate) const COPY_COLD: &str = "an open state has all referenced objects";
pub(crate) const COPY_MONOTONE: &str = "the served position never decreases";
pub(crate) const COPY_ROWS: &str = "a copy query returns all its rows or an error";
pub(crate) const COPY_FULL_STATE: &str = "an adopted state has all referenced objects";
pub(crate) const COPY_CATCH_UP: &str = "the reader eventually serves the last source commit";

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    now: u8,
    // Source location.
    /// The source head's commit number.
    version: u8,
    /// The source head's `LastModified`.
    head_time: u8,
    /// Each head version's live objects, as a bit set.
    live: [u8; V],
    /// Each head version's recorded removals not yet deleted at the source.
    removals: [u8; V],
    /// The uploads each head version's `LastModified` is `T_O` past, recorded
    /// only where the replica GC uses it.
    aged: [u8; V],
    used: u8,
    /// Ever referenced by a source head.
    published: u8,
    source: u8,
    /// Each object's store `LastModified`, which replication preserves.
    modified: [u8; N],
    /// When the source GC observed each recorded removal.
    removed: [Option<u8>; N],
    // Replica location.
    /// Head versions that have reached the replica.
    arrived: u8,
    /// The replica head: whichever version arrived last.
    replica_head: u8,
    /// When the replica head was last written.
    replica_time: u8,
    copied: u8,
    replica: u8,
    /// Versions that reached the replica before one of their objects.
    early: u8,
    /// When the replica GC first read each removal in a replicated head.
    timers: [Option<u8>; N],
    // Replica reader.
    held: u8,
    /// A conditional source head GET: when it was sent, whether the held head
    /// was still current, and which head it confirms.
    confirming: Option<(u8, bool, u8)>,
    confirmed: Option<(u8, u8)>,
    query: Option<(u8, u8)>,
    read: u8,
    result: Option<bool>,
    lagging: bool,
    // Violation and witness flags.
    bad_adopt: bool,
    bad_confirm: bool,
    lower_adopt: bool,
    bad_availability: bool,
    bad_rows: bool,
    waited: bool,
    late_error: bool,
    removed_collected: bool,
    orphan_collected: bool,
    deleted_collected: bool,
    committed_deleted: bool,
    copy_reader: CopyReader,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol witnesses"
)]
struct CopyReader {
    /// One immutable metadata dependency per version: a batch or spill for
    /// a tail commit, a root or page for a checkpoint.
    metadata: u8,
    deletes: u8,
    read: Option<u8>,
    served: Option<u8>,
    target: Option<u8>,
    checkpoint_missing: bool,
    frontier_missing: bool,
    gave_up_target: bool,
    rejected_lower: bool,
    waiting_head: Option<u8>,
    retried_log: bool,
    timely_catch_up: bool,
    pinned_error: bool,
    rebased: bool,
    opened_after_retirement: bool,
    query_after_missing_adoption: bool,
    // Observe reader actions' effects on both stores and their publication keys.
    wrote: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Action {
    Tick,
    Upload(usize),
    Publish(usize),
    Remove(usize),
    /// The source GC's empty commit, so an idle head's time advances.
    Bump,
    SourceExpire(usize),
    SourceSweep(usize),
    CopyObject(usize),
    CopyHead(u8),
    Adopt,
    Confirm,
    Respond,
    Start,
    Get(usize),
    /// The replica GC reads the replica head's recorded removals.
    ReplicaRead,
    ReplicaExpire(usize),
    ReplicaSweep(usize),
    CopyMetadata(u8),
    CopyDelete(usize),
    PollCopy,
    AdoptCopy,
    GiveUpCopyTarget,
    StartCopy,
}
/// The replica reader's box: its held and confirmed heads and its query, red
/// when the query broke a property (named by `query_outcome`) or the reader
/// adopted a head it must not.
fn reader_box(last: &State, n: usize) -> (String, Vec<String>, crate::explorer::Tone) {
    use crate::explorer::Tone;
    let mut lines = vec![format!("holds v{}", last.held)];
    if let Some((at, v)) = last.confirmed {
        lines.push(format!("confirmed v{v} at {at}"));
    }
    // A query keeps its start tick and the live set of the head it
    // confirmed, not that head's version.
    let (outcome, tone) =
        crate::explorer::query_outcome(last.result, last.bad_availability, last.bad_rows);
    if let Some((start, set)) = last.query {
        lines.push(format!(
            "query started {start} reads objects {}: {outcome}",
            set_label(set, n),
        ));
    }
    let tone = if tone == Tone::Bad || last.bad_adopt || last.lower_adopt {
        Tone::Bad
    } else {
        Tone::Actor
    };
    ("REPLICA READER".into(), lines, tone)
}
/// The replica head's references, and the ones whose objects have not reached
/// the replica yet.
fn replica_head_lines(refs: u8, replica: u8, n: usize) -> Vec<String> {
    let mut lines = vec![format!("references {}", set_label(refs, n))];
    if refs & !replica != 0 {
        lines.push(format!("not yet copied {}", set_label(refs & !replica, n)));
    }
    lines
}
/// The members of a bit set of objects or versions.
fn set_label(set: u8, n: usize) -> String {
    let members: Vec<String> = (0..n)
        .filter(|i| set & bit(*i) != 0)
        .map(|i| i.to_string())
        .collect();
    format!("{{{}}}", members.join(", "))
}
const fn bit(o: usize) -> u8 {
    1 << o
}
impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn replicated_copy(&self) -> bool {
        self.mode.starts_with("replicated-copy")
    }

    fn has(&self, flag: &str) -> bool {
        self.mode.contains(flag)
    }
    /// The reader graph adds one replica reader and one object; the GC graph
    /// has two objects and no reader.
    fn readers(&self) -> bool {
        self.has("readers")
    }
    /// The head-age sweep records an aged set per version, so its graph keeps
    /// one version fewer to stay tractable.
    fn versions(&self) -> usize {
        if self.has("orphan-head-age") {
            V - 1
        } else {
            V
        }
    }
    fn objects(&self) -> usize {
        if self.readers() { 1 } else { N }
    }
    fn commit(&self, s: &mut State, live: u8) {
        let v = usize::from(s.version) + 1;
        s.version += 1;
        s.head_time = s.now;
        if self.has("orphan-head-age") {
            // Uploads after this commit are younger than it, so the set is final.
            s.aged[v] = (0..N)
                .filter(|&o| s.used & bit(o) != 0 && s.now.saturating_sub(s.modified[o]) >= T_O)
                .fold(0, |m, o| m | bit(o));
        }
        s.live[v] = live;
        s.removals[v] = (0..N)
            .filter(|&o| s.removed[o].is_some())
            .fold(0, |m, o| m | bit(o));
    }
    /// The replica GC may delete a copy no replicated head mentions.
    fn sweepable(&self, s: &State, o: usize) -> bool {
        let head = usize::from(s.replica_head);
        if self.has("source-404-only") {
            return s.source & bit(o) == 0;
        }
        let mentioned = (s.live[head] | s.removals[head]) & bit(o) != 0;
        if mentioned || s.timers[o].is_some() {
            return false;
        }
        if self.has("orphan-no-source-check") {
            // Aged by the replica's own clock instead of a source HEAD.
            return s.now.saturating_sub(s.modified[o]) >= T_O;
        }
        if self.has("orphan-head-age") {
            // Aged by the replica head's `LastModified`, as the source sweep ages
            // uploads by the source head's.
            return s.aged[head] & bit(o) != 0;
        }
        // HEAD on the source returns 404.
        s.source & bit(o) == 0
    }
}
impl Protocol {
    fn copy_actions(s: &State, a: &mut Vec<Action>) {
        // A bounded stream: checkpoint with A, empty commit, add B, remove A
        // and checkpoint. The clock models retention. Target expiry is abstract.
        match s.version {
            0 => a.push(Action::Bump),
            1 => a.push(Action::Publish(1)),
            2 => a.push(Action::Remove(0)),
            _ if s.now <= T => a.push(Action::Tick),
            _ => {}
        }
        a.push(Action::SourceExpire(0));
        for o in 0..N {
            a.push(Action::CopyObject(o));
            a.push(Action::CopyDelete(o));
            if s.result.is_none() {
                a.push(Action::Get(o));
            }
        }
        for v in 0..=s.version {
            a.push(Action::CopyHead(v));
            a.push(Action::CopyMetadata(v));
        }
        a.extend([
            Action::PollCopy,
            Action::AdoptCopy,
            Action::GiveUpCopyTarget,
            Action::StartCopy,
        ]);
    }

    fn poll_copy(&self, s: &State, n: &mut State) -> Option<()> {
        let head = s.replica_head;
        let floor = self.copy_floor(head);
        if s.arrived == 0 || s.copy_reader.read == Some(head) {
            return None;
        }
        if s.copy_reader.read.is_some_and(|read| head < read) {
            n.copy_reader.rejected_lower = true;
            return Some(());
        }
        if n.copy_reader.target.is_some_and(|target| target < floor) {
            n.copy_reader.target = None;
        }
        let first = s
            .copy_reader
            .read
            .map_or(floor, |read| (read + 1).max(floor));
        let missing = (first..=head).find(|&v| s.copy_reader.metadata & bit(usize::from(v)) == 0);
        if let Some(missing) = missing {
            n.copy_reader.waiting_head = Some(head);
            if missing > first {
                n.copy_reader.read = Some(missing - 1);
            }
        } else {
            n.copy_reader.retried_log |= s.copy_reader.waiting_head == Some(head);
            n.copy_reader.read = Some(head);
        }
        if let Some(read) = n.copy_reader.read
            && read >= floor
            && Some(read) > s.copy_reader.served
            && n.copy_reader.target.is_none()
        {
            n.copy_reader.target = Some(read);
        }
        Some(())
    }

    fn copy_opening(&self, s: &State, candidate: u8) -> bool {
        s.copy_reader
            .served
            .is_none_or(|served| served < self.copy_floor(candidate))
    }

    fn copy_missing(&self, s: &State, candidate: u8) -> u8 {
        let missing = s.live[usize::from(candidate)] & !s.replica;
        if self.copy_opening(s, candidate) {
            return missing;
        }
        // Following may carry forward a confirmed file hidden by a replicated delete.
        let carried = s.copy_reader.served.map_or(0, |v| s.live[usize::from(v)]);
        missing & !(carried & s.copy_reader.deletes)
    }

    fn adopt_copy(&self, s: &State, n: &mut State) -> Option<()> {
        let read = s.copy_reader.read?;
        let served = s.copy_reader.served;
        let lower = self.has("adopt-lower")
            && served.is_some_and(|v| s.replica_head < v)
            && (0..=s.replica_head).all(|v| s.copy_reader.metadata & bit(usize::from(v)) != 0);
        let candidate = if lower {
            s.replica_head
        } else {
            s.copy_reader.target?
        };
        let floor = self.copy_floor(candidate);
        let opening = self.copy_opening(s, candidate);
        let missing = self.copy_missing(s, candidate) != 0;
        let skip_check = if opening {
            self.has("unchecked-checkpoint")
        } else {
            self.has("no-frontier")
        };
        if missing && !skip_check {
            return None;
        }
        n.copy_reader.checkpoint_missing |= opening && missing;
        n.copy_reader.frontier_missing |= !opening && missing;
        n.copy_reader.rebased |= opening && served.is_some();
        n.copy_reader.opened_after_retirement |= served.is_none()
            && candidate > floor
            && s.live[usize::from(floor)] & s.copy_reader.deletes != 0;
        n.bad_adopt |= s.live[usize::from(candidate)] & !s.replica != 0;
        n.lower_adopt |= served.is_some_and(|v| candidate < v);
        n.copy_reader.served = Some(candidate);
        n.copy_reader.target = (read > candidate).then_some(read);
        n.copy_reader.timely_catch_up |= candidate == COPY_LAST && s.now < T;
        Some(())
    }

    fn give_up_copy_target(&self, s: &State, n: &mut State) -> Option<()> {
        let target = s.copy_reader.target?;
        let read = s.copy_reader.read?;
        // Abstract expiry: the 15-minute delay is independent of retention ticks.
        if read <= target || self.copy_missing(s, target) == 0 {
            return None;
        }
        n.copy_reader.target = Some(read);
        n.copy_reader.gave_up_target = true;
        Some(())
    }

    fn copy_properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(COPY_ADOPTION, |_, s: &State| {
                !s.copy_reader.frontier_missing
            }),
            Property::always(COPY_COLD, |_, s: &State| !s.copy_reader.checkpoint_missing),
            Property::always(COPY_MONOTONE, |_, s: &State| !s.lower_adopt),
            Property::always("served does not exceed read", |_, s: &State| {
                s.copy_reader.served <= s.copy_reader.read
            }),
            Property::always(COPY_ROWS, |_, s: &State| {
                s.result != Some(true) || !s.bad_rows
            }),
            Property::always("the copy reader never writes or deletes", |_, s: &State| {
                !s.copy_reader.wrote
            }),
            Property::sometimes(
                "head arrives before a listed object and read waits",
                |_, s: &State| s.copy_reader.retried_log,
            ),
            Property::sometimes("a lower replicated head is ignored", |_, s: &State| {
                s.copy_reader.rejected_lower
            }),
            Property::sometimes(
                "the reader gives up a target and serves the last source commit",
                |_, s: &State| {
                    s.copy_reader.gave_up_target && s.copy_reader.served == Some(COPY_LAST)
                },
            ),
            Property::sometimes(
                "a query returns rows while the copy trails the source",
                |_, s: &State| s.lagging && s.result == Some(true),
            ),
            Property::sometimes(
                "a lagging query errors after a replicated delete beyond retention",
                |_, s: &State| s.late_error,
            ),
            Property::sometimes(
                "a query on a state adopted with a missing carried object errors",
                |_, s: &State| {
                    s.copy_reader.query_after_missing_adoption && s.result == Some(false)
                },
            ),
            Property::sometimes(
                "a pinned query can error after the replica catches up within retention",
                |_, s: &State| s.copy_reader.pinned_error,
            ),
        ];
        if self.has("retired-tail") {
            properties.push(Property::sometimes(
                "cold open serves a tail commit after a checkpoint file is deleted",
                |_, s: &State| s.copy_reader.opened_after_retirement,
            ));
        } else {
            properties.push(Property::sometimes(
                "a warm reader adopts a newer checkpoint",
                |_, s: &State| s.copy_reader.rebased,
            ));
        }
        if self.has("adoption-all-present") {
            properties.push(Property::always(COPY_FULL_STATE, |_, s: &State| {
                !s.bad_adopt
            }));
        } else {
            // Stateright checks this on terminal paths of the bounded stream.
            // With all delivery steps drained there is still only one visible head.
            properties.push(Property::eventually(
                COPY_CATCH_UP,
                |m: &Self, s: &State| {
                    s.copy_reader.served == Some(COPY_LAST)
                        || (!m.has("every-final-head")
                            && s.arrived == COPY_ALL_VERSIONS
                            && s.replica_head < COPY_LAST
                            && s.copy_reader.read != Some(COPY_LAST))
                },
            ));
            properties.push(Property::sometimes(
                "the reader serves the last source commit",
                |_, s: &State| s.copy_reader.served == Some(COPY_LAST),
            ));
        }
        properties
    }
    fn copy_floor(&self, head: u8) -> u8 {
        if head == COPY_LAST && !self.has("retired-tail") {
            COPY_LAST
        } else {
            0
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        if self.replicated_copy() {
            return vec![State {
                live: [bit(0), 0, 0, 0, 0],
                used: bit(0) | bit(1),
                published: bit(0),
                source: bit(0) | bit(1),
                ..State::default()
            }];
        }
        vec![State {
            arrived: 1,
            ..State::default()
        }]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        if self.replicated_copy() {
            Self::copy_actions(s, a);
            return;
        }
        if s.result.is_some() {
            return;
        }
        if s.now < HORIZON {
            a.push(Action::Tick);
        }
        let commits = usize::from(s.version) + 1 < self.versions();
        if commits {
            a.push(Action::Bump);
        }
        for o in 0..self.objects() {
            // Names are interchangeable, so uploads take them in order.
            if s.used & bit(o) == 0 && (o == 0 || s.used & bit(o - 1) != 0) {
                a.push(Action::Upload(o));
            }
            if commits {
                a.push(Action::Publish(o));
                a.push(Action::Remove(o));
            }
            a.push(Action::SourceExpire(o));
            a.push(Action::SourceSweep(o));
            a.push(Action::CopyObject(o));
            a.push(Action::ReplicaExpire(o));
            a.push(Action::ReplicaSweep(o));
            if self.readers() {
                a.push(Action::Get(o));
            }
        }
        for v in 1..=s.version {
            a.push(Action::CopyHead(v));
        }
        a.push(Action::ReplicaRead);
        if self.readers() {
            a.extend([
                Action::Adopt,
                Action::Confirm,
                Action::Respond,
                Action::Start,
            ]);
        }
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, s: &State, a: Action) -> Option<State> {
        let mut n = s.clone();
        let head = usize::from(s.version);
        if matches!(a, Action::Publish(_) | Action::Remove(_) | Action::Bump)
            && head + 1 >= self.versions()
        {
            return None;
        }
        match a {
            Action::Tick => n.now += 1,
            Action::Upload(o) => {
                n.used |= bit(o);
                n.source |= bit(o);
                n.modified[o] = s.now;
            }
            Action::Publish(o) => {
                // The writer refuses its upload once its base is T_O past it.
                if s.source & bit(o) == 0
                    || s.published & bit(o) != 0
                    || s.head_time.saturating_sub(s.modified[o]) >= T_O
                {
                    return None;
                }
                n.published |= bit(o);
                n.committed_deleted |= s.copied & !s.replica & bit(o) != 0;
                self.commit(&mut n, s.live[head] | bit(o));
            }
            Action::Remove(o) => {
                if s.live[head] & bit(o) == 0 {
                    return None;
                }
                n.removed[o] = Some(s.now);
                self.commit(&mut n, s.live[head] & !bit(o));
            }
            Action::Bump => self.commit(&mut n, s.live[head]),
            Action::SourceExpire(o) => {
                if s.now < s.removed[o]? + T {
                    return None;
                }
                n.removed[o] = None;
                n.source &= !bit(o);
            }
            Action::SourceSweep(o) => {
                if s.source & bit(o) == 0
                    || s.published & bit(o) != 0
                    || s.head_time.saturating_sub(s.modified[o]) < T_O
                {
                    return None;
                }
                n.source &= !bit(o);
            }
            Action::CopyObject(o) => {
                // The copy mode delivers an already queued version even if
                // the source has since deleted it.
                if (!self.replicated_copy() && s.source & bit(o) == 0) || s.copied & bit(o) != 0 {
                    return None;
                }
                n.copied |= bit(o);
                // A delivered delete marker hides an older queued version.
                n.replica |= bit(o) & !s.copy_reader.deletes;
            }
            Action::CopyHead(v) => {
                if s.arrived & bit(usize::from(v)) != 0 {
                    return None;
                }
                n.arrived |= bit(usize::from(v));
                n.replica_head = v;
                if self.has("replica-time") {
                    n.replica_time = s.now;
                }
                if s.live[usize::from(v)] & !s.copied != 0 {
                    n.early |= bit(usize::from(v));
                }
            }
            Action::CopyMetadata(v) => n.copy_reader.metadata |= bit(usize::from(v)),
            Action::CopyDelete(o) => {
                if s.used & !s.source & !s.copy_reader.deletes & bit(o) == 0 {
                    return None;
                }
                n.copy_reader.deletes |= bit(o);
                n.replica &= !bit(o);
            }
            Action::PollCopy => self.poll_copy(s, &mut n)?,
            Action::AdoptCopy => self.adopt_copy(s, &mut n)?,
            Action::GiveUpCopyTarget => self.give_up_copy_target(s, &mut n)?,
            Action::StartCopy => {
                let served = s.copy_reader.served?;
                if s.query.is_some() {
                    return None;
                }
                let refs = s.live[usize::from(served)];
                n.query = Some((s.now, refs));
                n.copy_reader.query_after_missing_adoption = s.bad_adopt && refs & !s.replica != 0;
                n.lagging = served < s.version;
                if refs == 0 {
                    n.result = Some(true);
                }
            }
            Action::Adopt => {
                let c = usize::from(s.replica_head);
                let holding = usize::from(s.held);
                if s.query.is_some() || c == holding || (c < holding && !self.has("adopt-lower")) {
                    return None;
                }
                // HEAD requests on the replica for every newly referenced object.
                if !self.has("no-frontier") && s.live[c] & !s.live[holding] & !s.replica != 0 {
                    return None;
                }
                n.bad_adopt |= s.live[c] & !s.replica != 0;
                n.lower_adopt |= c < holding;
                n.waited |= s.early & bit(c) != 0;
                n.held = s.replica_head;
                n.confirmed = None;
            }
            Action::Confirm => {
                let fresh = s
                    .confirmed
                    .is_some_and(|(at, v)| v == s.held && s.now - at <= S);
                if s.query.is_some()
                    || s.confirming.is_some()
                    || fresh
                    || s.live[usize::from(s.held)] == 0
                {
                    return None;
                }
                if self.has("replica-time") {
                    // The replica head's own `LastModified`, read from the replica.
                    if s.replica_head != s.held {
                        return None;
                    }
                    n.confirmed = Some((s.replica_time, s.held));
                } else {
                    // If-None-Match on the source head, evaluated when sent.
                    let current = s.version == s.held;
                    n.bad_confirm |= current && s.live[usize::from(s.held)] & !s.replica != 0;
                    n.confirming = Some((s.now, current, s.held));
                }
            }
            Action::Respond => {
                let (sent, current, v) = s.confirming?;
                n.confirming = None;
                if current && v == s.held {
                    n.confirmed = Some((sent, v));
                }
            }
            Action::Start => {
                let (at, v) = s.confirmed?;
                if s.query.is_some() || v != s.held || s.now - at > S {
                    return None;
                }
                n.query = Some((s.now, s.live[usize::from(v)]));
                n.confirmed = None;
                n.lagging = (usize::from(v) + 1..=head).any(|w| s.arrived & bit(w) == 0);
            }
            Action::Get(o) => {
                let (start, set) = s.query?;
                if set & bit(o) == 0 || s.read & bit(o) != 0 {
                    return None;
                }
                n.read |= bit(o);
                if s.replica & bit(o) == 0 {
                    n.bad_availability |= !self.replicated_copy() && s.now - start < T - S;
                    if self.has("missing-as-empty") {
                        n.bad_rows = true;
                    } else {
                        n.result = Some(false);
                        n.late_error |= !self.replicated_copy()
                            || (s.copy_reader.deletes & bit(o) != 0
                                && s.now - s.head_time > T
                                && s.copy_reader.served < Some(COPY_LAST));
                        n.copy_reader.pinned_error |= s.copy_reader.timely_catch_up
                            && s.copy_reader.served == Some(COPY_LAST);
                    }
                }
                if n.result.is_none() && set & !n.read == 0 {
                    n.result = Some(true);
                }
            }
            Action::ReplicaRead => {
                if self.has("source-404-only") {
                    return None;
                }
                let recorded = s.removals[usize::from(s.replica_head)] & s.replica;
                for o in 0..N {
                    if recorded & bit(o) != 0 && s.timers[o].is_none() {
                        n.timers[o] = Some(s.now);
                    }
                }
            }
            Action::ReplicaExpire(o) => {
                if s.replica & bit(o) == 0 {
                    return None;
                }
                let aged = if self.has("eu-age-only") {
                    // A lifecycle rule on the copy's age alone.
                    s.now.saturating_sub(s.modified[o]) >= T
                } else {
                    s.timers[o].is_some_and(|at| s.now >= at + T)
                };
                if !aged {
                    return None;
                }
                n.replica &= !bit(o);
                n.timers[o] = None;
                n.removed_collected |= s.published & bit(o) != 0;
            }
            Action::ReplicaSweep(o) => {
                if s.replica & bit(o) == 0 || !self.sweepable(s, o) {
                    return None;
                }
                n.replica &= !bit(o);
                n.timers[o] = None;
                if s.published & bit(o) == 0 {
                    n.orphan_collected = true;
                } else {
                    n.deleted_collected |= s.source & bit(o) == 0;
                }
            }
        }
        if self.replicated_copy()
            && matches!(
                a,
                Action::PollCopy
                    | Action::AdoptCopy
                    | Action::GiveUpCopyTarget
                    | Action::StartCopy
                    | Action::Get(_)
            )
        {
            n.copy_reader.wrote |= (n.source, n.replica, n.version, n.replica_head)
                != (s.source, s.replica, s.version, s.replica_head);
        }
        if n == *s { None } else { Some(n) }
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Tick => "the clock ticks".into(),
            Action::Upload(o) => format!("the writer uploads object {o} at the source"),
            Action::Publish(o) => format!("the writer commits a reference to object {o}"),
            Action::Remove(o) => format!("the writer removes object {o} from the head"),
            Action::Bump => "the source GC's empty commit moves the head".into(),
            Action::SourceExpire(o) => {
                format!("source GC deletes removed object {o} after retention")
            }
            Action::SourceSweep(o) => format!("source GC deletes orphan upload {o}"),
            Action::CopyObject(o) => format!("replication copies object {o} to the replica"),
            Action::CopyHead(v) => format!("replication copies head version {v} to the replica"),
            Action::CopyMetadata(v) => format!("replication copies log object for version {v}"),
            Action::CopyDelete(o) => {
                format!("replication delivers the source delete of object {o}")
            }
            Action::PollCopy => {
                "the replica reader polls the copy head and listed log objects".into()
            }
            Action::AdoptCopy => "the replica reader adopts its target from the copy log".into(),
            Action::GiveUpCopyTarget => "the replica reader gives up its timed-out target".into(),
            Action::StartCopy => "a query pins the served state on the copy".into(),
            Action::Adopt => "the replica reader adopts the replicated head".into(),
            Action::Confirm => {
                "the replica reader sends a conditional GET on the source head".into()
            }
            Action::Respond => "the source head GET responds".into(),
            Action::Start => "a query starts from the confirmed head".into(),
            Action::Get(o) => format!("the query reads object {o} from the replica"),
            Action::ReplicaRead => "replica GC reads the replicated removals".into(),
            Action::ReplicaExpire(o) => {
                format!("replica GC deletes its copy of removed object {o}")
            }
            Action::ReplicaSweep(o) => {
                format!("replica GC deletes its copy of object {o} the source no longer has")
            }
        }
    }
    fn format_step(&self, last_state: &State, action: Action) -> Option<String> {
        let s = self.next_state(last_state, action)?;
        if self.replicated_copy() {
            return Some(crate::explorer::summary(&[
                format!(
                    "clock {}, source head v{}, copy head v{}",
                    s.now, s.version, s.replica_head
                ),
                format!(
                    "read {:?}, target {:?}, served {:?}",
                    s.copy_reader.read, s.copy_reader.target, s.copy_reader.served
                ),
                format!(
                    "copy objects {}, log objects {}",
                    set_label(s.replica, N),
                    set_label(s.copy_reader.metadata, V)
                ),
            ]));
        }
        Some(crate::explorer::summary(&[
            format!(
                "retention T = {T}, staleness S = {S}, upload age T_O = {T_O}; clock {}",
                s.now
            ),
            format!("head versions at the replica: {}", set_label(s.arrived, V)),
            crate::explorer::flags(&[
                ("reader waited", s.waited),
                ("reader lagging", s.lagging),
                ("query error after retention", s.late_error),
                ("removed object collected", s.removed_collected),
                ("orphan collected", s.orphan_collected),
                ("BAD adopt", s.bad_adopt),
                ("BAD lower-version adopt", s.lower_adopt),
                ("BAD confirm", s.bad_confirm),
                ("BAD availability", s.bad_availability),
                ("BAD rows", s.bad_rows),
                ("BAD committed object deleted", s.committed_deleted),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let last = path.last_state().clone();
        let n = self.objects();
        let refs = |v: u8| last.live[usize::from(v)];
        let replica_refs = refs(last.replica_head);
        let mut boxes = vec![
            (
                format!("SOURCE HEAD v{} (at {})", last.version, last.head_time),
                vec![format!("references {}", set_label(refs(last.version), n))],
                Tone::Live,
            ),
            (
                "SOURCE STORE".into(),
                vec![format!("objects {}", set_label(last.source, n))],
                Tone::Live,
            ),
            (
                format!("REPLICA HEAD v{}", last.replica_head),
                replica_head_lines(replica_refs, last.replica, n),
                // Replication copies objects and heads in any order, so a
                // replicated head may name objects not yet copied; the property
                // concerns a reader adopting it, which the reader box shows.
                if replica_refs & !last.replica == 0 {
                    Tone::Live
                } else {
                    Tone::Staged
                },
            ),
            (
                "REPLICA STORE".into(),
                vec![format!("objects {}", set_label(last.replica, n))],
                Tone::Live,
            ),
        ];
        if self.replicated_copy() {
            let mut reader = reader_box(&last, n);
            reader.1[0] = format!(
                "read {:?}, target {:?}, served {:?}",
                last.copy_reader.read, last.copy_reader.target, last.copy_reader.served
            );
            boxes.push(reader);
        } else if self.readers() {
            boxes.push(reader_box(&last, n));
        }
        let (writer, source, replication, replica, reader, gc) = (0, 1, 2, 3, 4, 5);
        let lanes = ["writer", "source", "replication", "replica", "reader", "GC"]
            .map(String::from)
            .to_vec();
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let label = self.format_action(&action);
            let event = match action {
                Action::Tick => {
                    Event::on(source, format!("clock -> {}", after.now)).tone(Tone::Gone)
                }
                Action::Upload(_) | Action::Publish(_) | Action::Remove(_) => {
                    Event::on(writer, label).to(source)
                }
                Action::Bump | Action::SourceExpire(_) | Action::SourceSweep(_) => {
                    Event::on(gc, label).to(source)
                }
                Action::CopyObject(_)
                | Action::CopyHead(_)
                | Action::CopyMetadata(_)
                | Action::CopyDelete(_) => Event::on(replication, label).to(replica),
                Action::Adopt => {
                    let ok = after.held != before.held;
                    Event::on(
                        reader,
                        if ok {
                            format!("adopt v{}", after.held)
                        } else {
                            "adopt: nothing newer".into()
                        },
                    )
                    .to(replica)
                    .tone(if ok { Tone::Actor } else { Tone::Gone })
                }
                Action::Confirm => Event::on(reader, label).to(source).tone(Tone::Staged),
                Action::Respond => Event::on(source, label).to(reader),
                Action::PollCopy
                | Action::AdoptCopy
                | Action::GiveUpCopyTarget
                | Action::StartCopy => Event::on(reader, label).to(replica).tone(Tone::Actor),
                Action::Start => Event::on(reader, label).tone(Tone::Actor),
                Action::Get(o) => {
                    let (text, tone) = crate::explorer::fetch_event(
                        o,
                        before.replica & bit(o) != 0,
                        after.bad_availability && !before.bad_availability,
                        after.bad_rows && !before.bad_rows,
                        label,
                    );
                    Event::on(reader, text).to(replica).tone(tone)
                }
                Action::ReplicaRead | Action::ReplicaExpire(_) | Action::ReplicaSweep(_) => {
                    Event::on(gc, label).to(replica)
                }
            };
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(&boxes, &Timeline { lanes, events }))
    }
    fn properties(&self) -> Vec<Property<Self>> {
        if self.replicated_copy() {
            return self.copy_properties();
        }
        let mut properties = vec![Property::always(
            "replica GC never deletes an object the source head references",
            |_, s: &State| s.live[usize::from(s.version)] & s.copied & !s.replica == 0,
        )];
        if !self.readers() {
            properties.extend([
                Property::sometimes(
                    "replica GC reclaims a removed object from its replicated removal",
                    |_, s: &State| s.removed_collected,
                ),
                Property::sometimes(
                    "replica GC reclaims a removed object the source deleted",
                    |_, s: &State| s.deleted_collected,
                ),
                Property::sometimes("replica GC reclaims an orphan", |_, s: &State| {
                    s.orphan_collected
                }),
                Property::sometimes(
                    "replica keeps no copy the source deleted",
                    |_, s: &State| {
                        let all = bit(N) - 1;
                        s.used == all
                            && s.copied == all
                            && s.source == 0
                            && s.replica == 0
                            && s.published != 0
                            && s.published != all
                    },
                ),
            ]);
            if self.has("orphan-no-source-check") {
                properties.push(Property::sometimes(
                    "writer commits an upload the replica already deleted",
                    |_, s: &State| s.committed_deleted,
                ));
            }
            return properties;
        }
        if self.has("adoption-all-present") {
            properties.push(Property::always(
                "an adopted head references only objects in the replica",
                |_, s: &State| !s.bad_adopt,
            ));
        }
        properties.extend([
            Property::always(
                "a head confirmed current references only objects in the replica",
                |_, s: &State| !s.bad_confirm,
            ),
            Property::always("a reader never adopts a lower head", |_, s: &State| {
                !s.lower_adopt
            }),
            Property::always(
                "a query within the protection window never fails",
                |_, s: &State| !s.bad_availability,
            ),
            Property::always("rows or an error", |_, s: &State| {
                s.result != Some(true) || !s.bad_rows
            }),
            Property::sometimes(
                "head arrives before its objects and the reader waits",
                |_, s: &State| s.waited,
            ),
            Property::sometimes(
                "query returns rows while replication lags",
                |_, s: &State| s.lagging && s.result == Some(true),
            ),
            Property::sometimes("query past the protection window errors", |_, s: &State| {
                s.late_error
            }),
        ]);
        properties
    }
}

#[cfg(test)]
mod explorer_tests {
    use super::{Protocol, replica_head_lines, set_label};
    use stateright::Model;

    /// A query holds its start tick and the set of objects it reads, not a
    /// head version; the reader box names the set.
    #[test]
    fn query_names_its_object_set() {
        let model = Protocol::new("replicas-readers");
        let path =
            crate::explorer::path_to(&model, |s| s.query.is_some()).expect("a started query");
        let (start, set) = path.last_state().query.expect("query");
        let svg = model.as_svg(path).expect("replicas draws");
        let line = format!("query started {start} reads objects {}", set_label(set, 1));
        assert!(svg.contains(&line), "{line} missing");
        assert!(!svg.contains("query on v"), "{svg}");
    }

    /// Wrong rows from a missing object read as empty turn the reader box red
    /// and say so, like the query outcome elsewhere.
    #[test]
    fn wrong_rows_turn_the_reader_red() {
        let state = super::State {
            query: Some((0, 1)),
            result: Some(true),
            bad_rows: true,
            ..super::State::default()
        };
        let (_, lines, tone) = super::reader_box(&state, 1);
        assert_eq!(tone, crate::explorer::Tone::Bad);
        assert_eq!(
            lines.last().map(String::as_str),
            Some("query started 0 reads objects {0}: WRONG ROWS (a missing object read as empty)")
        );
    }

    /// A replicated head naming objects not yet copied is normal; the box says
    /// which ones rather than flagging a violation.
    #[test]
    fn uncopied_objects_are_listed() {
        assert_eq!(
            replica_head_lines(0b11, 0b01, 2),
            vec![
                "references {0, 1}".to_string(),
                "not yet copied {1}".to_string()
            ]
        );
        assert_eq!(
            replica_head_lines(0b01, 0b01, 2),
            vec!["references {0}".to_string()]
        );
    }
}
