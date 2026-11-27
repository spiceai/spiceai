// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A full refresh's completion markers in partition logs under an assignment
//! change. One executor holds partitions 0 and 1; one assignment change moves
//! it to 0 and 2. A refresh run captures the assignment generation and the
//! partitions held, commits each one's rows to that partition's log (a commit
//! to a partition it no longer holds is refused and fails the run), and on
//! completion checkpoints: it records a marker, carrying the run's source
//! version, in the log of each partition held when the marker is written, one
//! log at a time. The fix (81b5c8ef3b) checkpoints only when the run's
//! assignment generation is still current and holds the refresh parameters
//! read-locked through the checkpoint, while an assignment change takes their
//! write lock and owes a reload. The executor may crash once; on restart a
//! partition is loaded only if its log holds a marker, and the dataset is
//! loaded only when every partition it holds is, otherwise it owes a reload.
use stateright::{Model, Property};

const PARTITIONS: usize = 3;
const RUNS: usize = 4;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Run {
    generation: usize,
    set: [bool; PARTITIONS],
    version: usize,
    loaded: [bool; PARTITIONS],
    done: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Checkpoint {
    version: usize,
    marked: [bool; PARTITIONS],
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol facts, witnesses and violations"
)]
pub(crate) struct State {
    held: [bool; PARTITIONS],
    generation: usize,
    owed: bool,
    /// Each partition log's committed rows, by source version.
    rows: [Option<usize>; PARTITIONS],
    /// Each partition log's completion marker, by source version.
    markers: [Option<usize>; PARTITIONS],
    run: Option<Run>,
    checkpoint: Option<Checkpoint>,
    runs: usize,
    changed: bool,
    crashed: bool,
    down: bool,
    bad_restart: bool,
    skipped_overtaken: bool,
    partial_reloaded: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    StartRun,
    Load(usize),
    Complete,
    BeginCheckpoint,
    Mark(usize),
    EndCheckpoint,
    AssignmentChange,
    Crash,
    Restart,
}
impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn has(&self, mode: &str) -> bool {
        self.mode.contains(mode)
    }
    fn checks_generation(&self) -> bool {
        !self.has("no-generation-check")
    }
    fn read_lock(&self) -> bool {
        !self.has("no-generation-check") && !self.has("no-read-lock")
    }
    /// Whether a restart reads the dataset as loaded from its markers.
    fn loaded(&self, s: &State) -> bool {
        let held = (0..PARTITIONS).filter(|p| s.held[*p]);
        if self.has("partial-as-loaded") {
            held.clone().any(|p| s.markers[p].is_some())
        } else {
            held.clone().all(|p| s.markers[p].is_some())
        }
    }
    fn settled(s: &State) -> bool {
        !s.down
            && s.run.is_none()
            && s.checkpoint.is_none()
            && (0..PARTITIONS).all(|p| {
                !s.held[p] || s.markers[p].is_some_and(|m| s.rows[p].is_some_and(|r| r >= m))
            })
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            held: [true, true, false],
            generation: 0,
            owed: true,
            rows: [None; PARTITIONS],
            markers: [None; PARTITIONS],
            run: None,
            checkpoint: None,
            runs: 0,
            changed: false,
            crashed: false,
            down: false,
            bad_restart: false,
            skipped_overtaken: false,
            partial_reloaded: false,
        }]
    }
    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        actions.extend([
            Action::StartRun,
            Action::Complete,
            Action::BeginCheckpoint,
            Action::EndCheckpoint,
            Action::AssignmentChange,
            Action::Crash,
            Action::Restart,
        ]);
        for p in 0..PARTITIONS {
            actions.extend([Action::Load(p), Action::Mark(p)]);
        }
        crate::prune_for_simulation(self, s, actions);
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        if s.down && action != Action::Restart {
            return None;
        }
        match action {
            Action::StartRun => {
                if s.run.is_some() || s.checkpoint.is_some() || !s.owed || s.runs >= RUNS {
                    return None;
                }
                next.owed = false;
                next.runs += 1;
                next.run = Some(Run {
                    generation: s.generation,
                    set: s.held,
                    version: s.runs + 1,
                    loaded: [false; PARTITIONS],
                    done: false,
                });
            }
            Action::Load(p) => {
                let run = s.run?;
                if run.done || !run.set[p] || run.loaded[p] {
                    return None;
                }
                if s.held[p] {
                    next.rows[p] = Some(run.version);
                    next.run.as_mut()?.loaded[p] = true;
                } else {
                    // Refused: the partition is no longer this instance's.
                    next.run = None;
                    next.owed = true;
                }
            }
            Action::Complete => {
                let run = s.run?;
                if run.done || (0..PARTITIONS).any(|p| run.set[p] && !run.loaded[p]) {
                    return None;
                }
                next.run.as_mut()?.done = true;
            }
            Action::BeginCheckpoint => {
                let run = s.run?;
                if !run.done || s.checkpoint.is_some() {
                    return None;
                }
                next.run = None;
                if self.checks_generation() && run.generation != s.generation {
                    // A reload is owed since this run began: the reload
                    // records the checkpoint instead.
                    next.skipped_overtaken = true;
                } else {
                    next.checkpoint = Some(Checkpoint {
                        version: run.version,
                        marked: [false; PARTITIONS],
                    });
                }
            }
            Action::Mark(p) => {
                let c = s.checkpoint?;
                // In the log of each partition held when the marker is written.
                if !s.held[p] || c.marked[p] {
                    return None;
                }
                next.markers[p] = Some(c.version);
                next.checkpoint.as_mut()?.marked[p] = true;
            }
            Action::EndCheckpoint => {
                let c = s.checkpoint?;
                if (0..PARTITIONS).any(|p| s.held[p] && !c.marked[p]) {
                    return None;
                }
                next.checkpoint = None;
            }
            Action::AssignmentChange => {
                if s.changed || (self.read_lock() && s.checkpoint.is_some()) {
                    return None;
                }
                next.changed = true;
                next.generation += 1;
                next.held = [true, false, true];
                next.owed = true;
            }
            Action::Crash => {
                if s.crashed {
                    return None;
                }
                next.crashed = true;
                next.down = true;
                next.run = None;
                next.checkpoint = None;
            }
            Action::Restart => {
                if !s.down {
                    return None;
                }
                next.down = false;
                if self.loaded(s) {
                    // Served from the logs as loaded: every partition it holds
                    // must hold rows at or past the version it acknowledges.
                    let acknowledged = (0..PARTITIONS)
                        .filter_map(|p| if s.held[p] { s.markers[p] } else { None })
                        .min()
                        .unwrap_or(0);
                    next.bad_restart |= (0..PARTITIONS)
                        .any(|p| s.held[p] && s.rows[p].is_none_or(|r| r < acknowledged));
                } else {
                    next.partial_reloaded |= (0..PARTITIONS).any(|p| s.markers[p].is_some());
                    next.owed = true;
                }
            }
        }
        (next != *s).then_some(next)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "no partition is marked loaded without its rows",
                |_, s: &State| {
                    (0..PARTITIONS)
                        .all(|p| s.markers[p].is_none_or(|m| s.rows[p].is_some_and(|r| r >= m)))
                },
            ),
            Property::always(
                "a restart read as loaded serves every held partition's rows",
                |_, s: &State| !s.bad_restart,
            ),
            Property::eventually(
                "every held partition is eventually loaded and marked",
                |_, s: &State| Protocol::settled(s),
            ),
            Property::sometimes(
                "a refresh overtaken by an assignment change records no checkpoint",
                |_, s: &State| s.skipped_overtaken && Protocol::settled(s),
            ),
            Property::sometimes(
                "a partial checkpoint reads back as not loaded and reloads",
                |_, s: &State| s.partial_reloaded && Protocol::settled(s),
            ),
            Property::sometimes(
                "the newly assigned partition loaded and marked",
                |_, s: &State| s.changed && s.markers[2].is_some() && Protocol::settled(s),
            ),
        ]
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::StartRun => "refresh starts: captures the assignment and its partitions".into(),
            Action::Load(p) => format!("refresh commits partition {p}'s rows to its log"),
            Action::Complete => "refresh completes".into(),
            Action::BeginCheckpoint => {
                if self.checks_generation() {
                    "checkpoint begins if the assignment is the one the run captured".into()
                } else {
                    "checkpoint begins".into()
                }
            }
            Action::Mark(p) => format!("checkpoint writes the marker in partition {p}'s log"),
            Action::EndCheckpoint => "checkpoint ends".into(),
            Action::AssignmentChange => {
                "assignment changes: partition 1 moves away, partition 2 arrives; a reload is owed"
                    .into()
            }
            Action::Crash => "executor crashes".into(),
            Action::Restart => "executor restarts and reads its partitions' markers".into(),
        }
    }
    fn format_step(&self, before: &State, action: Action) -> Option<String> {
        let s = self.next_state(before, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "held {:?} at assignment generation {}; reload owed {}",
                s.held, s.generation, s.owed
            ),
            format!("rows {:?}; markers {:?}", s.rows, s.markers),
            format!("run {:?}; checkpoint {:?}", s.run, s.checkpoint),
            crate::explorer::flags(&[
                ("bad restart", s.bad_restart),
                ("overtaken run skipped", s.skipped_overtaken),
                ("partial checkpoint reloaded", s.partial_reloaded),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let s = path.last_state().clone();
        let boxes: Vec<(String, Vec<String>, Tone)> = (0..PARTITIONS)
            .map(|p| {
                (
                    format!("PARTITION {p} LOG"),
                    vec![
                        format!("rows {:?}", s.rows[p]),
                        format!("marker {:?}", s.markers[p]),
                        format!("held {}", s.held[p]),
                    ],
                    if s.markers[p].is_some_and(|m| s.rows[p].is_none_or(|r| r < m)) {
                        Tone::Bad
                    } else if s.held[p] {
                        Tone::Live
                    } else {
                        Tone::Gone
                    },
                )
            })
            .collect();
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let (lane, to) = match action {
                Action::StartRun | Action::Complete => (0, None),
                Action::Load(p) => (0, Some(2 + p)),
                Action::BeginCheckpoint | Action::EndCheckpoint => (1, None),
                Action::Mark(p) => (1, Some(2 + p)),
                Action::AssignmentChange | Action::Crash | Action::Restart => (5, None),
            };
            let mut event = Event::on(lane, self.format_action(&action));
            if let Some(to) = to {
                event = event.to(to);
            }
            if matches!(action, Action::Crash) {
                event = event.tone(Tone::Bad);
            }
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: vec![
                    "refresh".into(),
                    "checkpoint".into(),
                    "partition 0".into(),
                    "partition 1".into(),
                    "partition 2".into(),
                    "executor".into(),
                ],
                events,
            },
        ))
    }
}
