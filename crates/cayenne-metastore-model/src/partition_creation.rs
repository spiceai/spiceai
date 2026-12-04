// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A partition's registration and the creation of its log. A partition writer
//! registers partition P in the dataset log (`AddPartition` naming P's log
//! folder), then creates P's log head create-if-absent at its lease
//! generation, then commits data to it, which it acknowledges. Instance 0
//! writes P at generation 1 and may crash once; instance 1 may take P's lease
//! once at generation 2. An instance that opens P (a restart, or the takeover)
//! while holding P's lease finds it in the dataset log: registered with no
//! head, it creates the head (completes the interrupted creation); registered
//! with a head, it takes the head over, raising its generation; not
//! registered, it registers first. Every step of a writer runs only while it
//! holds P's lease, and a data commit only on a head at its generation.
use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Phase {
    Register,
    CreateHead,
    Write,
    Done,
    /// Opened P and found nothing it may do (the no-completion control).
    Idle,
    /// No longer holds P's lease.
    Stopped,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Writer {
    generation: usize,
    phase: Option<Phase>,
    crashed: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol facts and witnesses"
)]
pub(crate) struct State {
    registered: bool,
    /// P's log head and its lease generation.
    head: Option<usize>,
    /// Acknowledged data commits on P's log, by the generation of their writer.
    data: Vec<usize>,
    lease: usize,
    writers: [Writer; 2],
    crash_used: bool,
    completed_headless: bool,
    took_over_headless: bool,
    fenced: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Step(usize),
    Crash(usize),
    Restart(usize),
    Takeover,
}
impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn has(&self, mode: &str) -> bool {
        self.mode.contains(mode)
    }
    fn head_first(&self) -> bool {
        self.has("head-before-registration")
    }
    fn first_phase(&self) -> Phase {
        if self.head_first() {
            Phase::CreateHead
        } else {
            Phase::Register
        }
    }
    /// What an instance holding P's lease does on opening P.
    fn open(&self, s: &State, next: &mut State, generation: usize) -> Phase {
        match (s.registered, s.head) {
            (true, None) if self.has("no-headless-completion") => Phase::Idle,
            (true, None) => {
                next.head = Some(generation);
                next.completed_headless = true;
                Phase::Write
            }
            (true, Some(_)) => {
                next.head = Some(generation);
                Phase::Write
            }
            (false, _) => self.first_phase(),
        }
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            registered: false,
            head: None,
            data: vec![],
            lease: 1,
            writers: [
                Writer {
                    generation: 1,
                    phase: Some(self.first_phase()),
                    crashed: false,
                },
                Writer {
                    generation: 2,
                    phase: None,
                    crashed: false,
                },
            ],
            crash_used: false,
            completed_headless: false,
            took_over_headless: false,
            fenced: false,
        }]
    }
    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        actions.extend([
            Action::Step(0),
            Action::Step(1),
            Action::Crash(0),
            Action::Crash(1),
            Action::Restart(0),
            Action::Restart(1),
            Action::Takeover,
        ]);
        crate::prune_for_simulation(self, s, actions);
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        match action {
            Action::Step(i) => {
                let w = s.writers[i];
                let phase = w.phase?;
                if w.crashed || matches!(phase, Phase::Done | Phase::Idle | Phase::Stopped) {
                    return None;
                }
                if w.generation != s.lease {
                    next.writers[i].phase = Some(Phase::Stopped);
                    next.fenced = true;
                    return Some(next);
                }
                let after = match phase {
                    Phase::Register => {
                        next.registered = true;
                        if self.head_first() {
                            Phase::Done
                        } else {
                            Phase::CreateHead
                        }
                    }
                    Phase::CreateHead => {
                        if s.head.is_none() {
                            next.head = Some(w.generation);
                        }
                        Phase::Write
                    }
                    Phase::Write => {
                        if s.head != Some(w.generation) {
                            next.writers[i].phase = Some(Phase::Stopped);
                            next.fenced = true;
                            return Some(next);
                        }
                        next.data.push(w.generation);
                        if self.head_first() && !s.registered {
                            Phase::Register
                        } else {
                            Phase::Done
                        }
                    }
                    Phase::Done | Phase::Idle | Phase::Stopped => return None,
                };
                next.writers[i].phase = Some(after);
            }
            Action::Crash(i) => {
                let w = s.writers[i];
                if s.crash_used || w.crashed || w.phase.is_none() {
                    return None;
                }
                next.crash_used = true;
                next.writers[i].crashed = true;
            }
            Action::Restart(i) => {
                let w = s.writers[i];
                if !w.crashed {
                    return None;
                }
                next.writers[i].crashed = false;
                next.writers[i].phase = Some(if w.generation == s.lease {
                    self.open(s, &mut next, w.generation)
                } else {
                    Phase::Stopped
                });
            }
            Action::Takeover => {
                if s.lease != 1 {
                    return None;
                }
                next.lease = 2;
                next.took_over_headless = s.registered && s.head.is_none();
                let phase = self.open(s, &mut next, 2);
                next.writers[1].phase = Some(phase);
            }
        }
        (next != *s).then_some(next)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "no unregistered partition log with acknowledged data",
                |_, s: &State| s.data.is_empty() || s.registered,
            ),
            Property::eventually(
                "every registered partition eventually accepts writes",
                |_, s: &State| s.registered && s.data.contains(&s.lease),
            ),
            Property::sometimes(
                "crash between registration and head creation completed by the holder",
                |_, s: &State| s.completed_headless && !s.data.is_empty(),
            ),
            Property::sometimes(
                "takeover of a registered partition with no head",
                |_, s: &State| s.took_over_headless && s.data.contains(&2),
            ),
            Property::sometimes(
                "the old writer is fenced after the takeover",
                |_, s: &State| s.fenced && s.data.contains(&2),
            ),
        ]
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Step(i) => format!("instance {i} takes its next step on P"),
            Action::Crash(i) => format!("instance {i} crashes"),
            Action::Restart(i) => {
                format!("instance {i} restarts and opens P from the dataset log")
            }
            Action::Takeover => "instance 1 takes P's lease at g2 and opens P".into(),
        }
    }
    fn format_step(&self, before: &State, action: Action) -> Option<String> {
        let s = self.next_state(before, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "registered {}; P head {:?}; data {:?}; lease g{}",
                s.registered, s.head, s.data, s.lease
            ),
            format!(
                "instance 0 {:?}, instance 1 {:?}",
                s.writers[0].phase, s.writers[1].phase
            ),
            crate::explorer::flags(&[
                ("completed a headless partition", s.completed_headless),
                ("took over a headless partition", s.took_over_headless),
                ("fenced", s.fenced),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let s = path.last_state().clone();
        let boxes = vec![
            (
                "DATASET LOG".into(),
                vec![format!("AddPartition P: {}", s.registered)],
                Tone::Live,
            ),
            (
                format!("P LOG head {:?}", s.head),
                vec![format!("acknowledged data by generation {:?}", s.data)],
                if !s.data.is_empty() && !s.registered {
                    Tone::Bad
                } else if s.head.is_none() {
                    Tone::Staged
                } else {
                    Tone::Live
                },
            ),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let lane = match action {
                Action::Step(i) | Action::Crash(i) | Action::Restart(i) => i,
                Action::Takeover => 1,
            };
            let mut event = Event::on(lane, self.format_action(&action));
            if let Action::Step(_) | Action::Restart(_) | Action::Takeover = action {
                event = event.to(2);
            }
            if matches!(action, Action::Crash(_)) {
                event = event.tone(Tone::Bad);
            }
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: vec!["P's writer".into(), "replacement".into(), "logs".into()],
                events,
            },
        ))
    }
}

/// What one action of a trace leaves, as a replay through real logs compares
/// it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub action: String,
    /// P is registered in the dataset log.
    pub registered: bool,
    /// P's log head exists, and the generation it was created or taken over at.
    pub head: Option<usize>,
    /// Acknowledged data commits on P's log, by their writer's generation.
    pub data: Vec<usize>,
    /// The generation of P's lease.
    pub lease: usize,
    /// Each writer's next step: `register`, `create-head`, `write`, `done`,
    /// `idle` or `stopped`; `None` before it starts.
    pub phases: [Option<&'static str>; 2],
    pub crashed: [bool; 2],
}

/// Step `actions` through the model in `mode`, or `None` when one is not
/// enabled where it occurs.
#[must_use]
pub fn steps(mode: &str, actions: &[String]) -> Option<Vec<Step>> {
    let protocol = Protocol::new(mode);
    let stepped = crate::debug_steps(&protocol, actions)?;
    let phase = |p: Option<Phase>| {
        p.map(|p| match p {
            Phase::Register => "register",
            Phase::CreateHead => "create-head",
            Phase::Write => "write",
            Phase::Done => "done",
            Phase::Idle => "idle",
            Phase::Stopped => "stopped",
        })
    };
    Some(
        stepped
            .into_iter()
            .zip(actions)
            .map(|((_, s), action)| Step {
                action: action.clone(),
                registered: s.registered,
                head: s.head,
                data: s.data.clone(),
                lease: s.lease,
                phases: [phase(s.writers[0].phase), phase(s.writers[1].phase)],
                crashed: [s.writers[0].crashed, s.writers[1].crashed],
            })
            .collect(),
    )
}
