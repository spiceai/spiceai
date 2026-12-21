// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Creating a dataset while the name registry's writer moves between instances.
//!
//! Only the instance that holds the registry's lease registers a dataset. A
//! create takes three steps: look the dataset up (and mint a folder for an
//! unregistered one), create the dataset's log in that folder, then register
//! it. An instance that waits for a dataset the holder does not register asks
//! for the registry, and the holder hands it over between any two steps, also
//! while its own create is in flight. A registration by an instance that no
//! longer holds the registry is fenced, and its load fails and retries; one
//! that holds it again by the time it registers commits.
//!
//! The design: a registration commits only while the dataset is unregistered,
//! checked against the state it commits to, and a create that finds the
//! dataset registered opens the registered folder. The control
//! `unconditional` registers over whatever the registry holds, as a commit
//! that does not check: a create that began before the registry moved away
//! and back replaces the folder another instance registered and writes.
//!
//! The initial states cover two instances that both load the dataset (one
//! Spicepod on both), and a rolling update that adds it: instance 0 runs the
//! previous Spicepod and never loads it.
use stateright::{Model, Property};

const INSTANCES: usize = 2;
/// How many times the registry may move, which bounds the state space.
const MOVES: u8 = 3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) enum Status {
    #[default]
    Loading,
    /// Its log is created in the folder it proposed; it registers next.
    Created,
    Serving,
    Failed,
    /// Its Spicepod does not have the dataset.
    Absent,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct State {
    /// The folder the registry names for the dataset.
    registered: Option<u8>,
    /// The first folder ever registered: a registration never replaces it.
    first: Option<u8>,
    /// The instance whose lease the registry's head carries.
    writer: usize,
    moves: u8,
    status: [Status; INSTANCES],
    /// The folder each instance looked up or minted.
    proposal: [Option<u8>; INSTANCES],
    /// Whether the registry moved while the instance's create was in flight.
    spanned_move: [bool; INSTANCES],
    /// The folder each serving instance reads and writes.
    serves: [Option<u8>; INSTANCES],
    /// Witness: an instance whose create spanned a registry move found the
    /// dataset registered by the other instance when it came to register.
    adopted_after_move: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Look the dataset up; mint a folder when it is unregistered.
    Look(usize),
    /// Create the dataset's log in the folder looked up or minted.
    CreateLog(usize),
    /// Register the created log, or open the registered folder.
    Register(usize),
    /// The registry's holder hands it to the other instance, at its request.
    Handoff,
    /// A failed load starts again.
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
    fn unconditional(&self) -> bool {
        self.mode.contains("unconditional")
    }
    /// The folder instance `i` mints: unique to the instance.
    fn minted(i: usize) -> u8 {
        u8::try_from(i + 1).unwrap_or(u8::MAX)
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        [
            [Status::Loading, Status::Loading],
            [Status::Absent, Status::Loading],
        ]
        .into_iter()
        .map(|status| State {
            status,
            ..State::default()
        })
        .collect()
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        for i in 0..INSTANCES {
            match (s.status[i], s.proposal[i]) {
                (Status::Loading, None) => a.push(Action::Look(i)),
                (Status::Loading, Some(_)) => a.push(Action::CreateLog(i)),
                (Status::Created, _) => a.push(Action::Register(i)),
                (Status::Failed, _) => a.push(Action::Retry(i)),
                (Status::Serving | Status::Absent, _) => {}
            }
        }
        if s.moves < MOVES {
            a.push(Action::Handoff);
        }
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::Look(i) => {
                if let Some(folder) = s.registered {
                    n.status[i] = Status::Serving;
                    n.serves[i] = Some(folder);
                } else {
                    // Only the registry's holder creates; another instance
                    // waits until it holds the registry or the dataset is
                    // registered.
                    if s.writer != i {
                        return None;
                    }
                    n.proposal[i] = Some(Self::minted(i));
                    n.spanned_move[i] = false;
                }
            }
            Action::CreateLog(i) => n.status[i] = Status::Created,
            Action::Register(i) => {
                let proposal = s.proposal[i]?;
                n.proposal[i] = None;
                if s.writer != i {
                    // Fenced by the registry head's generation.
                    n.status[i] = Status::Failed;
                    return Some(n);
                }
                let folder = match s.registered {
                    Some(registered) if !self.unconditional() => {
                        if s.spanned_move[i] {
                            n.adopted_after_move = true;
                        }
                        registered
                    }
                    _ => {
                        n.registered = Some(proposal);
                        n.first.get_or_insert(proposal);
                        proposal
                    }
                };
                n.status[i] = Status::Serving;
                n.serves[i] = Some(folder);
            }
            Action::Handoff => {
                n.writer = 1 - s.writer;
                n.moves += 1;
                for i in 0..INSTANCES {
                    if s.proposal[i].is_some() {
                        n.spanned_move[i] = true;
                    }
                }
            }
            Action::Retry(i) => n.status[i] = Status::Loading,
        }
        Some(n)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("a registered folder is never replaced", |_, s: &State| {
                s.registered == s.first
            }),
            Property::always(
                "every serving instance reads the registered folder",
                |_, s: &State| {
                    (0..INSTANCES).all(|i| s.serves[i].is_none() || s.serves[i] == s.registered)
                },
            ),
            Property::sometimes(
                "a create that spanned registry moves opens the registered copy",
                |_, s: &State| {
                    s.adopted_after_move && s.status.iter().all(|status| *status == Status::Serving)
                },
            ),
            Property::sometimes(
                "the instance whose Spicepod adds the dataset serves it",
                |_, s: &State| s.status[0] == Status::Absent && s.status[1] == Status::Serving,
            ),
        ]
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let state = path.last_state().clone();
        let folder = |f: u8| format!("folder {f}");
        let mut boxes = vec![(
            "REGISTRY".to_string(),
            vec![
                state
                    .registered
                    .map_or_else(|| "dataset not registered".to_string(), folder),
                format!("written by instance {}", state.writer),
                format!("moved {} times", state.moves),
            ],
            if state.registered.is_some() {
                Tone::Live
            } else {
                Tone::Gone
            },
        )];
        for i in 0..INSTANCES {
            let mut lines = vec![format!("{:?}", state.status[i])];
            if let Some(p) = state.proposal[i] {
                lines.push(format!("creates in {}", folder(p)));
            }
            if state.spanned_move[i] {
                lines.push("its create spanned a registry move".to_string());
            }
            if let Some(f) = state.serves[i] {
                lines.push(format!("serves {}", folder(f)));
            }
            let stray = state.serves[i].is_some() && state.serves[i] != state.registered;
            boxes.push((
                format!("INSTANCE {i}"),
                lines,
                if stray || state.status[i] == Status::Failed {
                    Tone::Bad
                } else if state.status[i] == Status::Absent {
                    Tone::Gone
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
                    Action::Look(i) => Event::on(i, label).tone(Tone::Staged),
                    Action::CreateLog(i) => Event::on(i, label).tone(Tone::Live),
                    Action::Register(i) => Event::on(i, label).to(INSTANCES).tone(
                        if after.status[i] == Status::Failed {
                            Tone::Gone
                        } else {
                            Tone::Live
                        },
                    ),
                    Action::Handoff => Event::on(INSTANCES, label).tone(Tone::Staged),
                    Action::Retry(i) => Event::on(i, label).tone(Tone::Actor),
                };
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(&boxes, &Timeline { lanes, events }))
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Look(i) => format!("instance {i} looks the dataset up"),
            Action::CreateLog(i) => format!("instance {i} creates the dataset's log"),
            Action::Register(i) => format!("instance {i} registers the dataset"),
            Action::Handoff => "the registry moves to the other instance".to_string(),
            Action::Retry(i) => format!("instance {i} retries the load"),
        }
    }
}
