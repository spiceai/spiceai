// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A full-text index committed with the table. The writer uploads index segments
//! at fresh names, holds them in its record of uncommitted uploads, and commits a
//! revision that names the segment set; merges replace segments and retire the
//! ones they replace. Retired segments are deleted T after their retirement, and
//! an orphan sweep, judging from a view that may be stale, retires segments no
//! revision names through a record conditional on that view. A replica confirms
//! the head, opens the confirmed revision's segments, then publishes its scan
//! view; if opening takes longer than its freshness bound, it publishes the scan
//! view anyway and search lags (the bound lifts). Queries read the scan view's
//! revision and the opened search revision, each until T after its confirmation.
use std::collections::{BTreeMap, BTreeSet};

use stateright::{Model, Property};

/// Segments the writer may create.
const SEGMENTS: u8 = 4;
/// Revisions the writer may commit after the first.
const COMMITS: usize = 3;
/// Last tick of the clock.
const CLOCK: u8 = 5;
/// Retention T, in ticks.
const RETENTION: u8 = 2;
/// The replica's freshness bound, in ticks.
const BOUND: u8 = 1;
/// Queries the replica answers.
const QUERIES: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Query {
    /// The revision the scan reads, and when that revision was confirmed.
    scan: u8,
    scan_confirmed: u8,
    /// The revision search reads, and when that revision was confirmed.
    search: u8,
    search_confirmed: u8,
    /// The bound had lifted: search was behind the scan when the query started.
    lifted: bool,
    done: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    clock: u8,
    /// The segment set each committed revision names; the last is the head.
    revisions: Vec<BTreeSet<u8>>,
    /// Retired segments and the tick of their retirement.
    retired: BTreeMap<u8, u8>,
    /// Segments in the store.
    store: BTreeSet<u8>,
    /// The writer's record: segments it uploaded and has not committed.
    uploaded: BTreeSet<u8>,
    /// Segments a commit named before they were uploaded (a control only).
    named_early: BTreeSet<u8>,
    next: u8,
    /// The revision the orphan sweep judged from, if it has judged.
    sweep_view: Option<u8>,
    /// The newest head the replica confirmed, and when its GET was sent.
    confirmed: u8,
    confirmed_at: u8,
    /// The revision the replica's searcher has open, and when it was confirmed.
    opened: u8,
    opened_at: u8,
    /// The revision the replica's scans read, and when it was confirmed.
    view: u8,
    view_at: u8,
    queries: Vec<Option<Query>>,
    /// A replica opening a revision found a segment it names missing.
    missing_on_open: bool,
    /// A query read a deleted segment.
    read_deleted: bool,
    merged: bool,
    swept: bool,
    orphan_retired: bool,
    lifted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Tick,
    Upload,
    Commit(u8),
    Merge(u8, u8, u8),
    Sweep(u8),
    JudgeOrphans,
    RetireOrphans,
    Confirm,
    Open,
    Publish,
    Lift,
    Start(usize),
    Read(usize),
}

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }

    fn has(&self, t: &str) -> bool {
        self.mode.contains(t)
    }

    /// Every segment some revision up to `view` names, live or since retired.
    fn named_up_to(s: &State, view: u8) -> BTreeSet<u8> {
        s.revisions[..=usize::from(view)]
            .iter()
            .flatten()
            .copied()
            .collect()
    }

    fn head(s: &State) -> u8 {
        u8::try_from(s.revisions.len() - 1).unwrap_or(u8::MAX)
    }

    /// Retires the segments `before` names and `after` does not.
    fn retire(&self, next: &mut State, before: &BTreeSet<u8>, after: &BTreeSet<u8>) {
        for seg in before.difference(after) {
            if self.has("no-retire") {
                // Deleted at once instead of kept for T.
                next.store.remove(seg);
            } else {
                next.retired.insert(*seg, next.clock);
            }
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            clock: 0,
            revisions: vec![BTreeSet::new()],
            retired: BTreeMap::new(),
            store: BTreeSet::new(),
            uploaded: BTreeSet::new(),
            named_early: BTreeSet::new(),
            next: 0,
            sweep_view: None,
            confirmed: 0,
            confirmed_at: 0,
            opened: 0,
            opened_at: 0,
            view: 0,
            view_at: 0,
            queries: vec![None; QUERIES],
            missing_on_open: false,
            read_deleted: false,
            merged: false,
            swept: false,
            orphan_retired: false,
            lifted: false,
        }]
    }

    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        a.extend([
            Action::Tick,
            Action::Upload,
            Action::JudgeOrphans,
            Action::RetireOrphans,
            Action::Confirm,
            Action::Open,
            Action::Publish,
            Action::Lift,
        ]);
        for seg in 0..SEGMENTS {
            a.push(Action::Commit(seg));
            a.push(Action::Sweep(seg));
            for x in 0..SEGMENTS {
                for y in (x + 1)..SEGMENTS {
                    a.push(Action::Merge(x, y, seg));
                }
            }
        }
        for q in 0..QUERIES {
            a.extend([Action::Start(q), Action::Read(q)]);
        }
        crate::prune_for_simulation(self, s, a);
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        let head = Self::head(s);
        let live = s.revisions[usize::from(head)].clone();
        let can_commit = s.revisions.len() <= COMMITS;
        match action {
            Action::Tick => {
                if s.clock >= CLOCK {
                    return None;
                }
                next.clock += 1;
            }
            Action::Upload => {
                if s.next >= SEGMENTS && s.named_early.is_empty() {
                    return None;
                }
                // A segment a control committed before its upload is uploaded now.
                if let Some(&seg) = s.named_early.iter().next() {
                    next.named_early.remove(&seg);
                    next.store.insert(seg);
                } else {
                    next.store.insert(s.next);
                    next.uploaded.insert(s.next);
                    next.next += 1;
                }
            }
            Action::Commit(seg) => {
                if !can_commit || live.contains(&seg) || s.retired.contains_key(&seg) {
                    // A record may not make a retired segment live again.
                    return None;
                }
                let early = self.has("segments-after-commit") && seg == s.next;
                if !s.uploaded.contains(&seg) && !early {
                    return None;
                }
                if early {
                    next.next += 1;
                    next.named_early.insert(seg);
                }
                next.uploaded.remove(&seg);
                let mut set = live;
                set.insert(seg);
                next.revisions.push(set);
            }
            Action::Merge(x, y, seg) => {
                if !can_commit
                    || !live.contains(&x)
                    || !live.contains(&y)
                    || !s.uploaded.contains(&seg)
                    || s.retired.contains_key(&seg)
                {
                    return None;
                }
                next.uploaded.remove(&seg);
                let mut set = live.clone();
                set.remove(&x);
                set.remove(&y);
                set.insert(seg);
                self.retire(&mut next, &live, &set);
                next.revisions.push(set);
                next.merged = true;
            }
            Action::Sweep(seg) => {
                let retired_at = *s.retired.get(&seg)?;
                // Deleted only once more than T has passed since its retirement.
                if s.clock.saturating_sub(retired_at) <= RETENTION {
                    return None;
                }
                next.store.remove(&seg);
                next.retired.remove(&seg);
                next.swept = true;
            }
            Action::JudgeOrphans => {
                if s.sweep_view.is_some() {
                    return None;
                }
                next.sweep_view = Some(head);
            }
            Action::RetireOrphans => {
                let view = s.sweep_view?;
                next.sweep_view = None;
                // The sweep runs beside the writer and cannot see its record.
                let named = Self::named_up_to(s, view);
                let orphans: Vec<u8> = s
                    .store
                    .iter()
                    .filter(|seg| !named.contains(seg) && !s.retired.contains_key(seg))
                    .copied()
                    .collect();
                if self.has("orphan-direct-delete") {
                    for seg in &orphans {
                        next.store.remove(seg);
                    }
                } else if view == head {
                    // The record that retires them is conditional on the view.
                    for seg in &orphans {
                        next.retired.insert(*seg, s.clock);
                    }
                }
                next.orphan_retired |= !orphans.is_empty();
            }
            Action::Confirm => {
                next.confirmed = head;
                next.confirmed_at = s.clock;
            }
            Action::Open => {
                // A confirmation older than T may name reclaimed segments: the
                // replica confirms again before it opens.
                if s.opened >= s.confirmed || s.clock > s.confirmed_at.saturating_add(RETENTION) {
                    return None;
                }
                let needed = &s.revisions[usize::from(s.confirmed)];
                next.missing_on_open |= !needed.is_subset(&s.store);
                next.opened = s.confirmed;
                next.opened_at = s.confirmed_at;
            }
            Action::Publish => {
                let open_first = !self.has("view-before-open");
                if s.view >= s.confirmed || (open_first && s.opened < s.confirmed) {
                    return None;
                }
                next.view = s.confirmed;
                next.view_at = s.confirmed_at;
            }
            Action::Lift => {
                // Opening has taken longer than the freshness bound.
                if s.view >= s.confirmed
                    || s.opened >= s.confirmed
                    || s.clock.saturating_sub(s.confirmed_at) <= BOUND
                {
                    return None;
                }
                next.view = s.confirmed;
                next.view_at = s.confirmed_at;
                next.lifted = true;
            }
            Action::Start(q) => {
                if s.queries[q].is_some() {
                    return None;
                }
                next.queries[q] = Some(Query {
                    scan: s.view,
                    scan_confirmed: s.view_at,
                    search: s.opened.min(s.view),
                    search_confirmed: if s.opened <= s.view {
                        s.opened_at
                    } else {
                        s.view_at
                    },
                    lifted: s.opened < s.view && !self.has("view-before-open"),
                    done: false,
                });
            }
            Action::Read(q) => {
                let query = s.queries[q]?;
                if query.done {
                    return None;
                }
                let deadline = query.scan_confirmed.min(query.search_confirmed);
                // A query stops at T after its confirmation, before any read.
                if s.clock > deadline.saturating_add(RETENTION) {
                    next.queries[q] = Some(Query {
                        done: true,
                        ..query
                    });
                } else {
                    let segs = &s.revisions[usize::from(query.search)];
                    next.read_deleted |= !segs.is_subset(&s.store);
                    next.queries[q] = Some(Query {
                        done: true,
                        ..query
                    });
                }
            }
        }
        if next == *s {
            return None;
        }
        Some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Tick => "the clock ticks".into(),
            Action::Upload => "the writer uploads a segment".into(),
            Action::Commit(seg) => format!("the writer commits a revision adding segment {seg}"),
            Action::Merge(x, y, seg) => {
                format!("the writer commits a merge of segments {x} and {y} into {seg}")
            }
            Action::Sweep(seg) => format!("the retirement sweep deletes segment {seg}"),
            Action::JudgeOrphans => "the orphan sweep takes its view".into(),
            Action::RetireOrphans => "the orphan sweep retires what its view does not name".into(),
            Action::Confirm => "the replica confirms the head".into(),
            Action::Open => "the replica opens the confirmed revision's segments".into(),
            Action::Publish => "the replica publishes its scan view".into(),
            Action::Lift => "the replica's bound lifts: its scan view moves ahead".into(),
            Action::Start(q) => format!("query {q} starts"),
            Action::Read(q) => format!("query {q} reads"),
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "a query's scan and search answer one revision unless the bound lifted",
                |_, s: &State| {
                    s.queries
                        .iter()
                        .flatten()
                        .all(|q| q.lifted || q.scan == q.search)
                },
            ),
            Property::always("no query reads a deleted segment", |_, s: &State| {
                !s.read_deleted
            }),
            Property::always(
                "every segment a committed revision names is stored when a replica opens it",
                |_, s: &State| !s.missing_on_open,
            ),
            Property::sometimes("a merge retires segments", |_, s: &State| s.merged),
            Property::sometimes("a retired segment is deleted after T", |_, s: &State| {
                s.swept
            }),
            Property::sometimes("the orphan sweep retires an upload", |_, s: &State| {
                s.orphan_retired
            }),
            Property::sometimes("the bound lifts", |_, s: &State| s.lifted),
            Property::sometimes(
                "a query reads a revision a merge replaced",
                |_, s: &State| {
                    s.merged
                        && s.queries
                            .iter()
                            .flatten()
                            .any(|q| q.done && usize::from(q.search) + 1 < s.revisions.len())
                },
            ),
        ]
    }
}
