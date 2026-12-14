// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Two instances that start together on one state location both load a dataset
//! no instance has created yet.
//!
//! Loading a dataset that keeps its data files in the location takes two steps.
//! The instance first looks the dataset up: a registered dataset gives it the
//! stored folder, and an unregistered one makes it mint a folder of its own (a
//! name with a fresh id). It then creates the dataset with that folder: a
//! conditional create in the registry, which another instance's create can beat
//! between the two steps. The `definitions` model makes the two steps one, so it
//! has no such interleaving.
//!
//! The design: a minted folder is a proposal, not part of the definition. An
//! instance whose create finds the dataset registered opens it in the stored
//! folder, and compares only the definition. Each control removes one part of
//! that rule: `folder-in-definition` compares the minted folder with the stored
//! one as a setting (refusing a matching definition), and `keeps-own-folder`
//! skips the comparison but serves the folder it minted.
use stateright::{Model, Property};

const INSTANCES: usize = 2;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) enum Status {
    #[default]
    Loading,
    Serving,
    Failed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct State {
    /// The registered dataset: its folder and the definition it was built from.
    registered: Option<(u8, u8)>,
    /// Each instance's definition.
    definition: [u8; INSTANCES],
    status: [Status; INSTANCES],
    /// The folder each instance looked up or minted, before it creates.
    proposal: [Option<u8>; INSTANCES],
    /// The folder each serving instance reads and writes.
    serves: [Option<u8>; INSTANCES],
    /// Witness: an instance's create found the dataset another instance
    /// registered after this one looked.
    lost_race: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// An instance looks the dataset up, and mints a folder when it is not
    /// registered.
    Look(usize),
    /// An instance creates the dataset with the folder it looked up or minted.
    Create(usize),
    /// A failed instance retries the load from the lookup.
    Retry(usize),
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
    /// The folder instance `i` mints: a fresh id, unique to the instance.
    fn minted(i: usize) -> u8 {
        u8::try_from(i + 1).unwrap_or(u8::MAX)
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        // The same Spicepod on both instances, and two different ones, which
        // must still refuse each other's copy.
        [[0, 0], [0, 1]]
            .into_iter()
            .map(|definition| State {
                definition,
                ..State::default()
            })
            .collect()
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        for i in 0..INSTANCES {
            match (s.status[i], s.proposal[i]) {
                (Status::Loading, None) => a.push(Action::Look(i)),
                (Status::Loading, Some(_)) => a.push(Action::Create(i)),
                (Status::Failed, _) => a.push(Action::Retry(i)),
                (Status::Serving, _) => {}
            }
        }
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Look(i) => {
                n.proposal[i] = Some(s.registered.map_or(Self::minted(i), |(folder, _)| folder));
            }
            Action::Create(i) => {
                let proposal = s.proposal[i]?;
                n.proposal[i] = None;
                match s.registered {
                    None => {
                        n.registered = Some((proposal, s.definition[i]));
                        n.status[i] = Status::Serving;
                        n.serves[i] = Some(proposal);
                    }
                    Some((folder, definition)) => {
                        if folder != proposal {
                            n.lost_race = true;
                        }
                        let refused = definition != s.definition[i]
                            || (self.has("folder-in-definition") && folder != proposal);
                        if refused {
                            n.status[i] = Status::Failed;
                        } else {
                            n.status[i] = Status::Serving;
                            n.serves[i] = Some(if self.has("keeps-own-folder") {
                                proposal
                            } else {
                                folder
                            });
                        }
                    }
                }
            }
            Action::Retry(i) => {
                // A retry of a refused definition is refused again; only a load
                // that could now succeed is a new state.
                if s.registered.is_some_and(|(_, d)| d != s.definition[i]) {
                    return None;
                }
                n.status[i] = Status::Loading;
            }
        }
        Some(n)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "an instance fails only for a different definition",
                |_, s: &State| {
                    (0..INSTANCES).all(|i| {
                        s.status[i] != Status::Failed
                            || s.registered.is_some_and(|(_, d)| d != s.definition[i])
                    })
                },
            ),
            Property::always(
                "every serving instance reads the registered folder",
                |_, s: &State| {
                    (0..INSTANCES).all(|i| {
                        s.serves[i].is_none() || s.serves[i] == s.registered.map(|(f, _)| f)
                    })
                },
            ),
            Property::always(
                "an instance serves only a copy of its own definition",
                |_, s: &State| {
                    (0..INSTANCES).all(|i| {
                        s.status[i] != Status::Serving
                            || s.registered.is_some_and(|(_, d)| d == s.definition[i])
                    })
                },
            ),
            Property::sometimes(
                "both instances of one Spicepod serve the copy after one lost the race",
                |_, s: &State| {
                    s.lost_race
                        && s.definition[0] == s.definition[1]
                        && s.status.iter().all(|status| *status == Status::Serving)
                },
            ),
            Property::sometimes(
                "the other Spicepod's instance is refused the copy",
                |_, s: &State| {
                    s.definition[0] != s.definition[1] && s.status.contains(&Status::Failed)
                },
            ),
        ]
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let state = path.last_state().clone();
        let folder = |f: u8| format!("folder {f}");
        let mut boxes = vec![match state.registered {
            None => (
                "REGISTRY".to_string(),
                vec!["dataset not registered".to_string()],
                Tone::Gone,
            ),
            Some((f, d)) => (
                "REGISTRY".to_string(),
                vec![folder(f), format!("definition {d}")],
                Tone::Live,
            ),
        }];
        for i in 0..INSTANCES {
            let mut lines = vec![
                format!("definition {}", state.definition[i]),
                format!("{:?}", state.status[i]),
            ];
            if let Some(p) = state.proposal[i] {
                lines.push(format!("creates with {}", folder(p)));
            }
            if let Some(f) = state.serves[i] {
                lines.push(format!("serves {}", folder(f)));
            }
            let stray =
                state.serves[i].is_some() && state.serves[i] != state.registered.map(|r| r.0);
            boxes.push((
                format!("INSTANCE {i}"),
                lines,
                if stray || state.status[i] == Status::Failed {
                    Tone::Bad
                } else {
                    Tone::Actor
                },
            ));
        }
        let lanes = vec![
            "instance 0".to_string(),
            "instance 1".to_string(),
            "registry".to_string(),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let label = self.format_action(&action);
            let event =
                match action {
                    Action::Look(i) => Event::on(i, label).to(INSTANCES).tone(Tone::Staged),
                    Action::Create(i) => Event::on(i, label).to(INSTANCES).tone(
                        if after.status[i] == Status::Failed {
                            Tone::Gone
                        } else {
                            Tone::Live
                        },
                    ),
                    Action::Retry(i) => Event::on(i, label).tone(Tone::Actor),
                };
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(&boxes, &Timeline { lanes, events }))
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Look(i) => {
                format!("instance {i} looks the dataset up (minting a folder if unregistered)")
            }
            Action::Create(i) => format!("instance {i} creates the dataset with its folder"),
            Action::Retry(i) => format!("instance {i} retries the load"),
        }
    }
}
