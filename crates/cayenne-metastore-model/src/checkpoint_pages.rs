// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Paged checkpoints: reusing the floor's pages, and collecting the rest.
//!
//! A checkpoint lists pages. The writer stages the checkpoint at `at` from
//! the floor's: a page whose content the floor lists is listed again by
//! reference, and any other is uploaded under a name that carries `at`, so
//! no two attempts share a name. Uploads take several steps and the writer
//! may abandon an attempt, leaving its pages behind. Recording the checkpoint
//! moves the floor.
//!
//! The collector collects at a floor that came due, which may be any recorded
//! floor up to the current one, or one below a floor another collector has
//! already collected at: it lists the pages it may delete, then deletes them
//! with the checkpoints below that floor. It reads only that floor's
//! checkpoint, and lists a page written at or below the floor that the
//! checkpoint does not list. A checkpoint another collection deleted reads as
//! gone, and the collector then lists no page. A fenced writer's delayed
//! upload may create it again (`Recreate`), listing no page; the head
//! published each floor with its checkpoint's digest, and the collector
//! treats one that does not match it as gone. A page written above the floor may belong to an
//! attempt still staging, and the floor only moves up, so an attempt at or
//! below it can never record. A later checkpoint lists an old page only if its
//! own floor did, so the floor collected at lists every old page a later one
//! does. A reader of a deleted checkpoint polls again: the retention a floor
//! waits before it comes due (the `window` family) makes that rare.
//!
//! The safety property: every page a retained checkpoint (the one collected
//! at and every recorded one above it) lists is present.
//! Controls: `reuse-found-present` lists an object found present with the
//! right content rather than one the floor lists (an orphan the collector has
//! chosen); `reuse-older-floor` lists a page an older floor's checkpoint
//! lists but the floor's does not; `collect-ignores-floor` collects pages
//! written above the floor;
//! `collect-ignores-listing` collects every page written below the floor;
//! `collect-trusts-recreated` reads a checkpoint created again as if it were
//! the floor's.
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

/// Attempts the run makes.
const ATTEMPTS: u8 = 3;
/// Distinct page contents.
const CONTENTS: u8 = 2;

/// A page object: the checkpoint that wrote it and its content.
type Page = (u8, u8);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Stage {
    at: u8,
    listed: Vec<Page>,
    pending: Vec<Page>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct State {
    store: BTreeSet<Page>,
    recorded: BTreeMap<u8, Vec<Page>>,
    floor: u8,
    /// The floor the last deletion collected at; checkpoints below it are gone.
    collected: u8,
    next: u8,
    stage: Option<Stage>,
    /// The floor the collector chose to collect at, and the pages it listed.
    chosen: Option<(u8, Vec<Page>)>,
    /// Deleted checkpoints a fenced writer created again, listing no page.
    recreated: BTreeSet<u8>,
    polled: Option<u8>,
    bad_read: bool,
    reused: bool,
    orphan_collected: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Stage the next attempt with these contents (a bit mask).
    Stage(u8),
    Upload(usize),
    Record,
    Abandon,
    /// Collect at this recorded floor.
    Choose(u8),
    /// A fenced writer's delayed upload creates this deleted checkpoint again.
    Recreate(u8),
    Delete,
    Poll,
    Read,
}

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }

    fn retained(state: &State) -> impl Iterator<Item = &Page> {
        state
            .recorded
            .range(state.collected..)
            .flat_map(|(_, pages)| pages)
    }

    /// What the checkpoint at `floor` lists when read, or `None` when it is
    /// gone or, unless the mode trusts it, created again by a fenced writer.
    fn listing<'a>(&self, state: &'a State, floor: u8) -> Option<&'a [Page]> {
        if floor >= state.collected {
            Some(&state.recorded[&floor])
        } else if state.recreated.contains(&floor) && self.mode.contains("collect-trusts-recreated")
        {
            Some(&[])
        } else {
            None
        }
    }

    fn collectable(&self, state: &State, floor: u8, page: Page) -> bool {
        let Some(listing) = self.listing(state, floor) else {
            return false;
        };
        let listed = listing.contains(&page);
        if self.mode.contains("collect-ignores-listing") {
            return page.0 < floor;
        }
        if self.mode.contains("collect-ignores-floor") {
            return !listed;
        }
        page.0 <= floor && !listed
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            store: BTreeSet::new(),
            recorded: BTreeMap::from([(0, Vec::new())]),
            floor: 0,
            collected: 0,
            next: 1,
            stage: None,
            chosen: None,
            recreated: BTreeSet::new(),
            polled: None,
            bad_read: false,
            reused: false,
            orphan_collected: false,
        }]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        match &s.stage {
            None if s.next <= ATTEMPTS => {
                a.extend((1..(1 << CONTENTS)).map(Action::Stage));
            }
            None => {}
            Some(stage) => {
                a.extend((0..stage.pending.len()).map(Action::Upload));
                if stage.pending.is_empty() {
                    a.push(Action::Record);
                }
                a.push(Action::Abandon);
            }
        }
        if s.chosen.is_none() {
            a.extend(
                s.recorded
                    .range(..=s.floor)
                    .map(|(&floor, _)| Action::Choose(floor)),
            );
        } else {
            a.push(Action::Delete);
        }
        a.extend(
            s.recorded
                .range(1..s.collected.max(1))
                .filter(|(floor, _)| !s.recreated.contains(*floor))
                .map(|(&floor, _)| Action::Recreate(floor)),
        );
        if s.polled.is_none() {
            a.push(Action::Poll);
        } else {
            a.push(Action::Read);
        }
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Stage(mask) => {
                let at = s.next;
                n.next += 1;
                // `reuse-older-floor` reuses a page any recorded checkpoint
                // lists, not only the floor's, which breaks the chain the
                // collector relies on.
                let floor: Vec<Page> = if self.mode.contains("reuse-older-floor") {
                    s.recorded.values().flatten().copied().collect()
                } else {
                    s.recorded[&s.floor].clone()
                };
                let mut stage = Stage {
                    at,
                    listed: Vec::new(),
                    pending: Vec::new(),
                };
                for content in (0..CONTENTS).filter(|c| mask & (1 << c) != 0) {
                    let reuse = floor.iter().find(|p| p.1 == content).copied().or_else(|| {
                        self.mode
                            .contains("reuse-found-present")
                            .then(|| s.store.iter().find(|p| p.1 == content).copied())
                            .flatten()
                    });
                    if let Some(page) = reuse {
                        stage.listed.push(page);
                        n.reused |= page.0 < at;
                    } else {
                        stage.listed.push((at, content));
                        stage.pending.push((at, content));
                    }
                }
                n.stage = Some(stage);
            }
            Action::Upload(i) => {
                let stage = n.stage.as_mut()?;
                let page = stage.pending.remove(i);
                n.store.insert(page);
            }
            Action::Record => {
                let stage = n.stage.take()?;
                n.recorded.insert(stage.at, stage.listed);
                n.floor = stage.at;
            }
            Action::Abandon => n.stage = None,
            Action::Recreate(floor) => {
                n.recreated.insert(floor);
            }
            Action::Choose(floor) => {
                n.chosen = Some((
                    floor,
                    s.store
                        .iter()
                        .copied()
                        .filter(|page| self.collectable(s, floor, *page))
                        .collect(),
                ));
            }
            Action::Delete => {
                let (floor, chosen) = n.chosen.take()?;
                n.collected = n.collected.max(floor);
                for page in chosen {
                    n.store.remove(&page);
                    n.orphan_collected |= !s.recorded.values().flatten().any(|p| *p == page);
                }
            }
            Action::Poll => n.polled = Some(s.floor),
            Action::Read => {
                let at = n.polled.take()?;
                // A reader whose checkpoint is no longer retained polls again.
                if at >= s.collected {
                    n.bad_read |= !s.recorded[&at].iter().all(|p| s.store.contains(p));
                }
            }
        }
        (n != *s).then_some(n)
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Stage(mask) => format!("stage the next checkpoint with contents {mask:#b}"),
            Action::Upload(i) => format!("upload the staged checkpoint's pending page {i}"),
            Action::Record => "record the staged checkpoint as the floor".into(),
            Action::Abandon => "abandon the staged checkpoint, leaving its pages".into(),
            Action::Choose(floor) => {
                format!("collector lists the pages it may delete at floor {floor}")
            }
            Action::Recreate(floor) => {
                format!("a fenced writer creates the deleted checkpoint at {floor} again")
            }
            Action::Delete => "collector deletes the pages it listed".into(),
            Action::Poll => "reader polls the floor".into(),
            Action::Read => "reader reads its checkpoint's pages".into(),
        }
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("retained checkpoints are whole", |_, s: &State| {
                Self::retained(s).all(|p| s.store.contains(p))
            }),
            Property::always("a retained checkpoint reads whole", |_, s: &State| {
                !s.bad_read
            }),
            Property::sometimes(
                "a page is listed again by a later checkpoint",
                |_, s: &State| s.reused,
            ),
            Property::sometimes(
                "an abandoned attempt's page is collected",
                |_, s: &State| s.orphan_collected,
            ),
        ]
    }
}
