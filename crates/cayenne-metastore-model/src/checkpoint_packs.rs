// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Checkpoints whose objects pack their pages: a checkpoint object carries
//! the pages it writes, and references the rest in older checkpoint objects.
//!
//! The writer stages the checkpoint at `at` from the floor's: a page whose
//! content the floor's checkpoint uses is kept by reference (the object that
//! holds it, and its position there, as a bitmap per object), and every
//! other page goes into the object at `at` itself. The writer may also write
//! a used page again into its own object (repacking, so an old object stops
//! being referenced): the implementation does so for the pages of an object
//! it would use less than half of, and of the smallest beyond `MAX_PACKS`,
//! which the model's free choice of what to repack covers. The object is created
//! in one write, so it is whole or absent; the writer may abandon an attempt
//! before or after the write. Recording the checkpoint moves the floor.
//!
//! The collector collects at a floor that came due: it reads that floor's
//! checkpoint, and lists the objects it may delete: an object written at or
//! below the floor, other than the floor's own, that the floor's checkpoint
//! does not reference. A checkpoint object below the floor is not deleted
//! for being below it: it may hold pages a retained checkpoint uses. A
//! checkpoint below the floor collected at is no longer read as a checkpoint
//! (a reader polls again), but its object stays while referenced. A fenced
//! writer's delayed upload may create a deleted object again with other
//! content (`Recreate`); readers check each index and page against its
//! digest, and the collector treats a floor checkpoint whose digest differs
//! from the head's as gone.
//!
//! The safety property: every object a retained checkpoint (the one collected
//! at and every recorded one above it) needs, its own and every one it
//! references, is present with the content that checkpoint saw.
//! Controls: `collect-below-floor` deletes every checkpoint object below the
//! floor, as if each held only its own checkpoint; `reuse-found-present`
//! keeps a page from any object found present, not only those the floor
//! uses; `reuse-older-floor` keeps a page an older floor's checkpoint uses
//! but the floor's does not; `collect-ignores-floor` collects objects written
//! above the floor; `collect-trusts-recreated` reads a checkpoint object
//! created again as if it were the floor's.
use stateright::{Model, Property};
use std::collections::{BTreeMap, BTreeSet};

/// Attempts the run makes.
const ATTEMPTS: u8 = 3;
/// Distinct page contents.
const CONTENTS: u8 = 2;

/// A page: the checkpoint object that holds it and its content.
type Page = (u8, u8);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Stage {
    at: u8,
    listed: Vec<Page>,
    written: bool,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag records one sometimes-property the checker reaches"
)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct State {
    /// Present checkpoint objects, and whether each holds the content its
    /// writer gave it (`false`: a fenced writer created it again).
    store: BTreeMap<u8, bool>,
    recorded: BTreeMap<u8, Vec<Page>>,
    floor: u8,
    /// The highest floor collected at; checkpoints below it are not read.
    collected: u8,
    next: u8,
    stage: Option<Stage>,
    /// The floor the collector chose to collect at, and the objects it listed.
    chosen: Option<(u8, Vec<u8>)>,
    polled: Option<u8>,
    bad_read: bool,
    reused: bool,
    repacked: bool,
    old_object_kept: bool,
    orphan_collected: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Stage the next attempt with these contents, writing the contents in
    /// the second mask into its own object even when the floor lists them.
    Stage(u8, u8),
    Write,
    Record,
    Abandon,
    /// Collect at this recorded floor.
    Choose(u8),
    /// A fenced writer's delayed upload creates this deleted object again.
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

    /// The objects the checkpoint at `at` needs: its own, and each one it
    /// references.
    fn needs(at: u8, listed: &[Page]) -> BTreeSet<u8> {
        listed
            .iter()
            .map(|page| page.0)
            .chain(std::iter::once(at))
            .collect()
    }

    fn whole(state: &State, at: u8) -> bool {
        Self::needs(at, &state.recorded[&at])
            .iter()
            .all(|object| state.store.get(object) == Some(&true))
    }

    /// What the checkpoint at `floor` references when read, or `None` when
    /// its object is gone or, unless the mode trusts it, created again.
    fn listing(&self, state: &State, floor: u8) -> Option<BTreeSet<u8>> {
        match state.store.get(&floor) {
            Some(true) => Some(Self::needs(floor, &state.recorded[&floor])),
            Some(false) if self.mode.contains("collect-trusts-recreated") => {
                Some(BTreeSet::from([floor]))
            }
            _ => None,
        }
    }

    fn collectable(&self, state: &State, floor: u8, object: u8) -> bool {
        if object == 0 {
            // The empty checkpoint every log starts from is never written.
            return false;
        }
        if self.mode.contains("collect-below-floor") {
            return object < floor;
        }
        let Some(referenced) = self.listing(state, floor) else {
            return false;
        };
        if self.mode.contains("collect-ignores-floor") {
            return !referenced.contains(&object);
        }
        object <= floor && !referenced.contains(&object)
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            store: BTreeMap::from([(0, true)]),
            recorded: BTreeMap::from([(0, Vec::new())]),
            floor: 0,
            collected: 0,
            next: 1,
            stage: None,
            chosen: None,
            polled: None,
            bad_read: false,
            reused: false,
            repacked: false,
            old_object_kept: false,
            orphan_collected: false,
        }]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        match &s.stage {
            None if s.next <= ATTEMPTS => {
                for mask in 1..(1 << CONTENTS) {
                    for fresh in 0..(1 << CONTENTS) {
                        if fresh & !mask == 0 {
                            a.push(Action::Stage(mask, fresh));
                        }
                    }
                }
            }
            None => {}
            Some(stage) => {
                if stage.written {
                    a.push(Action::Record);
                } else {
                    a.push(Action::Write);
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
        // A deleted object an earlier attempt named can be created again.
        a.extend(
            (1..s.next)
                .filter(|at| !s.store.contains_key(at))
                .map(Action::Recreate),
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
            Action::Stage(mask, fresh) => {
                let at = s.next;
                n.next += 1;
                let floor: Vec<Page> = if self.mode.contains("reuse-older-floor") {
                    s.recorded.values().flatten().copied().collect()
                } else if self.mode.contains("reuse-found-present") {
                    // Pages in objects found present, older floors' first.
                    let mut present: Vec<Page> = s
                        .recorded
                        .iter()
                        .filter(|(at, _)| **at != s.floor)
                        .flat_map(|(_, pages)| pages)
                        .filter(|page| s.store.get(&page.0) == Some(&true))
                        .copied()
                        .collect();
                    present.extend(s.recorded[&s.floor].iter().copied());
                    present
                } else {
                    s.recorded[&s.floor].clone()
                };
                let mut listed = Vec::new();
                for content in (0..CONTENTS).filter(|c| mask & (1 << c) != 0) {
                    let reuse = floor.iter().find(|p| p.1 == content).copied();
                    match reuse {
                        Some(page) if fresh & (1 << content) == 0 => {
                            listed.push(page);
                            n.reused = true;
                        }
                        Some(_) => {
                            listed.push((at, content));
                            n.repacked = true;
                        }
                        None => listed.push((at, content)),
                    }
                }
                n.stage = Some(Stage {
                    at,
                    listed,
                    written: false,
                });
            }
            Action::Write => {
                let stage = n.stage.as_mut()?;
                // Create if absent: when another writer created the name
                // first, the write fails and the attempt can only be
                // abandoned.
                if s.store.contains_key(&stage.at) {
                    return None;
                }
                stage.written = true;
                n.store.insert(stage.at, true);
            }
            Action::Record => {
                let stage = n.stage.take()?;
                n.recorded.insert(stage.at, stage.listed);
                n.floor = stage.at;
            }
            Action::Abandon => n.stage = None,
            Action::Recreate(at) => {
                n.store.insert(at, false);
            }
            Action::Choose(floor) => {
                n.chosen = Some((
                    floor,
                    s.store
                        .keys()
                        .copied()
                        .filter(|object| self.collectable(s, floor, *object))
                        .collect(),
                ));
            }
            Action::Delete => {
                let (floor, chosen) = n.chosen.take()?;
                n.collected = n.collected.max(floor);
                for object in chosen {
                    n.store.remove(&object);
                    n.orphan_collected |= !s.recorded.contains_key(&object);
                }
                // An object below the floor collected at that a retained
                // checkpoint references stays.
                n.old_object_kept |= n
                    .recorded
                    .range(n.collected..)
                    .flat_map(|(_, pages)| pages)
                    .any(|page| page.0 < n.collected && n.store.contains_key(&page.0));
            }
            Action::Poll => n.polled = Some(s.floor),
            Action::Read => {
                let at = n.polled.take()?;
                // A reader whose checkpoint is no longer retained polls again.
                if at >= s.collected {
                    n.bad_read |= !Self::whole(s, at);
                }
            }
        }
        (n != *s).then_some(n)
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Stage(mask, fresh) => format!(
                "stage the next checkpoint with contents {mask:#b}, writing {fresh:#b} into its own object"
            ),
            Action::Write => "write the staged checkpoint's object".into(),
            Action::Record => "record the staged checkpoint as the floor".into(),
            Action::Abandon => "abandon the staged checkpoint, leaving its object".into(),
            Action::Choose(floor) => {
                format!("collector lists the objects it may delete at floor {floor}")
            }
            Action::Recreate(at) => {
                format!("a fenced writer creates the deleted object at {at} again")
            }
            Action::Delete => "collector deletes the objects it listed".into(),
            Action::Poll => "reader polls the floor".into(),
            Action::Read => "reader reads its checkpoint's pages".into(),
        }
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("retained checkpoints are whole", |_, s: &State| {
                s.recorded
                    .range(s.collected..)
                    .all(|(&at, _)| Self::whole(s, at))
            }),
            Property::always("a retained checkpoint reads whole", |_, s: &State| {
                !s.bad_read
            }),
            Property::sometimes(
                "a page is listed again by a later checkpoint",
                |_, s: &State| s.reused,
            ),
            Property::sometimes("a listed page is repacked", |_, s: &State| s.repacked),
            Property::sometimes(
                "an object below the collected floor is kept for its pages",
                |_, s: &State| s.old_object_kept,
            ),
            Property::sometimes(
                "an abandoned attempt's object is collected",
                |_, s: &State| s.orphan_collected,
            ),
        ]
    }
}
