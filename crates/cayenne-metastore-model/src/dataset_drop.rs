// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A dataset is dropped by one instance while another still has its log open, and
//! either creates it again.
//!
//! A drop takes three steps: it commits the table's removal on the dataset's log,
//! marks the log's folder and unregisters the name, and later deletes the folder. The
//! log's lease and the registry's move between the instances at any point, and a drop
//! can stop after any step.
//!
//! The design: a create on an opened log commits only while the log holds the
//! dataset, an unregistration only while the registry names the dropped folder, and a
//! registered log without the dataset is a drop to finish. A drop that finds no dataset
//! on the log it has open drops the one the registry names. Each control removes one
//! rule: `takes-a-table-again` lets a create put the dataset back on a dropped log,
//! `unregisters-any-folder` unregisters the name whatever folder it names, and
//! `misses-the-new-dataset` reports no dataset without reading the registry.
//! Creating a log and registering it is one step here; `registry-create` splits it.
use stateright::{Model, Property};

const INSTANCES: usize = 2;
const FOLDERS: usize = 3;
const MOVES: u8 = 4;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Table {
    /// The log is not created yet.
    #[default]
    NoLog,
    Live,
    Dropped,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct Log {
    /// The dataset's table on the log.
    table: Table,
    /// The instance that holds the log's lease.
    holder: usize,
    /// The folder is marked as dropped.
    marked: bool,
    deleted: bool,
    /// Its drop stopped before it unregistered the dataset.
    stopped: bool,
}

impl Log {
    fn holds_table(&self) -> bool {
        self.table == Table::Live
    }

    fn serves(&self) -> bool {
        self.holds_table() && !self.deleted
    }
}

/// What the schedule so far has shown.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Failures {
    /// A deletion removed a folder that held the dataset.
    lost: bool,
    /// A drop reported no dataset while the registry named one.
    missed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct State {
    logs: [Log; FOLDERS],
    /// The folder the registry names for the dataset.
    registered: Option<usize>,
    registry_holder: usize,
    /// The log each instance routes the dataset to.
    route: [Option<usize>; INSTANCES],
    /// A drop whose table is gone and whose unregistration has not run.
    dropping: [Option<usize>; INSTANCES],
    moves: u8,
    failures: Failures,
    /// Witness: a create finished a drop that stopped.
    finished_drop: bool,
    /// Witness: an instance forgot a dropped log it had open.
    forgot: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    DropTable(usize),
    Unregister(usize),
    /// The drop stops before it unregisters the dataset.
    StopDrop(usize),
    Delete(usize),
    Create(usize),
    MoveLog(usize),
    MoveRegistry,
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

    /// Mark `folder`, then unregister the dataset if `i` writes the registry.
    fn unregister(&self, s: &mut State, i: usize, folder: usize) {
        s.logs[folder].marked = true;
        if s.registry_holder == i
            && (s.registered == Some(folder) || self.has("unregisters-any-folder"))
        {
            s.registered = None;
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        let mut state = State {
            registered: Some(0),
            route: [Some(0); INSTANCES],
            ..State::default()
        };
        state.logs[0].table = Table::Live;
        vec![state]
    }

    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        for (i, dropping) in s.dropping.iter().enumerate() {
            if dropping.is_some() {
                a.extend([Action::Unregister(i), Action::StopDrop(i)]);
            } else {
                a.push(Action::DropTable(i));
                a.push(Action::Create(i));
            }
        }
        for (folder, log) in s.logs.iter().enumerate() {
            if log.marked && !log.deleted && s.registered != Some(folder) {
                a.push(Action::Delete(folder));
            }
            if log.table != Table::NoLog && !log.deleted && s.moves < MOVES {
                a.push(Action::MoveLog(folder));
            }
        }
        if s.moves < MOVES {
            a.push(Action::MoveRegistry);
        }
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut n = s.clone();
        match action {
            Action::DropTable(i) => {
                let live = |folder: &usize| s.logs[*folder].serves();
                if let Some(folder) = s.route[i].filter(live) {
                    if s.logs[folder].holder != i {
                        return None;
                    }
                    n.logs[folder].table = Table::Dropped;
                    n.dropping[i] = Some(folder);
                } else {
                    // The drop starts again on the log it finds, or reports none.
                    let found = if self.has("misses-the-new-dataset") {
                        None
                    } else {
                        s.registered.filter(live)
                    };
                    n.route[i] = found;
                    n.failures.missed |= found.is_none() && s.logs.iter().any(Log::holds_table);
                }
            }
            Action::Unregister(i) => {
                let folder = s.dropping[i]?;
                self.unregister(&mut n, i, folder);
                n.dropping[i] = None;
                n.route[i] = None;
            }
            Action::StopDrop(i) => {
                n.logs[s.dropping[i]?].stopped = true;
                n.dropping[i] = None;
            }
            Action::Delete(folder) => {
                n.failures.lost |= s.logs[folder].holds_table();
                n.logs[folder].deleted = true;
            }
            Action::Create(i) => match (s.route[i], s.registered) {
                (Some(folder), _) => {
                    let log = s.logs[folder];
                    if log.serves() {
                        return None;
                    }
                    if self.has("takes-a-table-again") && log.holder == i && !log.deleted {
                        n.logs[folder].table = Table::Live;
                    } else {
                        n.route[i] = None;
                        n.forgot = true;
                    }
                }
                (None, Some(folder)) if s.logs[folder].holds_table() => n.route[i] = Some(folder),
                (None, Some(folder)) => {
                    if s.registry_holder != i {
                        return None;
                    }
                    self.unregister(&mut n, i, folder);
                    n.finished_drop |= s.logs[folder].stopped && n.registered.is_none();
                }
                (None, None) => {
                    let folder = s.logs.iter().position(|log| log.table == Table::NoLog)?;
                    if s.registry_holder != i {
                        return None;
                    }
                    n.logs[folder] = Log {
                        holder: i,
                        table: Table::Live,
                        ..Log::default()
                    };
                    n.registered = Some(folder);
                    n.route[i] = Some(folder);
                }
            },
            Action::MoveLog(folder) => {
                n.logs[folder].holder = 1 - s.logs[folder].holder;
                n.moves += 1;
            }
            Action::MoveRegistry => {
                n.registry_holder = 1 - s.registry_holder;
                n.moves += 1;
            }
        }
        (n != *s).then_some(n)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("no deletion removes the dataset", |_, s: &State| {
                !s.failures.lost
            }),
            Property::always(
                "the registry names the log that holds the dataset",
                |_, s: &State| {
                    s.logs
                        .iter()
                        .enumerate()
                        .all(|(folder, log)| !log.holds_table() || s.registered == Some(folder))
                },
            ),
            Property::always(
                "a drop reports no dataset only when there is none",
                |_, s: &State| !s.failures.missed,
            ),
            Property::sometimes("a create finishes a drop that stopped", |_, s: &State| {
                s.finished_drop && s.logs.iter().any(Log::holds_table)
            }),
            Property::sometimes(
                "both instances serve the dataset created after one forgot the dropped log",
                |_, s: &State| {
                    s.forgot
                        && s.registered.is_some_and(|folder| {
                            folder > 0 && s.route.iter().all(|route| *route == Some(folder))
                        })
                },
            ),
        ]
    }

    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let state = path.last_state().clone();
        let mut boxes = vec![(
            "REGISTRY".to_string(),
            vec![
                state.registered.map_or_else(
                    || "dataset not registered".to_string(),
                    |folder| format!("folder {folder}"),
                ),
                format!("held by instance {}", state.registry_holder),
            ],
            Tone::Actor,
        )];
        for (folder, log) in state
            .logs
            .iter()
            .enumerate()
            .filter(|(_, log)| log.table != Table::NoLog)
        {
            let tone = match (log.holds_table(), log.deleted) {
                (true, true) => Tone::Bad,
                (true, false) => Tone::Live,
                (false, _) => Tone::Gone,
            };
            boxes.push((
                format!("FOLDER {folder}"),
                vec![
                    format!("held by instance {}", log.holder),
                    format!("dataset: {}", log.holds_table()),
                    format!("marked: {}, deleted: {}", log.marked, log.deleted),
                ],
                tone,
            ));
        }
        let lanes = vec![
            "instance 0".to_string(),
            "instance 1".to_string(),
            "storage".to_string(),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let label = self.format_action(&action);
            let event = match action {
                Action::DropTable(i) | Action::Unregister(i) | Action::StopDrop(i) => {
                    Event::on(i, label).to(INSTANCES).tone(Tone::Gone)
                }
                Action::Create(i) => Event::on(i, label).to(INSTANCES).tone(Tone::Live),
                Action::Delete(_) | Action::MoveLog(_) | Action::MoveRegistry => {
                    Event::on(INSTANCES, label).tone(Tone::Staged)
                }
            };
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(&boxes, &Timeline { lanes, events }))
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::DropTable(i) => format!("instance {i} drops the table"),
            Action::Unregister(i) => format!("instance {i} unregisters the dataset"),
            Action::StopDrop(i) => format!("instance {i}'s drop stops"),
            Action::Delete(folder) => format!("folder {folder} is deleted"),
            Action::Create(i) => format!("instance {i} creates the dataset"),
            Action::MoveLog(folder) => format!("folder {folder}'s lease moves"),
            Action::MoveRegistry => "the registry's lease moves".to_string(),
        }
    }
}
