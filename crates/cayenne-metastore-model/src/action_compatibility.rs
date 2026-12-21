// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! An older reader encountering an action understood by the serial oracle,
//! and a newer reader opening a log an older writer wrote.
//!
//! A record holds a known action or one of a kind the older reader does not
//! know (`ReplaceFiles`, say). The older reader replays every record or
//! refuses the dataset; it never skips one (I11). Mode `skip` skips unknown
//! records, and fails I11.
//!
//! With `upgrade`, an older writer appends first, then a newer one. The newer
//! build adds a check on an existing action: a position delete must name a
//! live data file. An older writer committed such deletes without the check,
//! so a record it wrote may fail it. The newer writer checks the records it
//! builds and never commits one that fails. Replay and checkpoint loads must
//! still accept every committed record: mode `upgrade-check-in-apply` puts the
//! check in the replay of committed records as well, and the newer reader then
//! refuses to open a log the older writer wrote.
use stateright::{Model, Property};
#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    skip: bool,
    upgrade: bool,
    check_in_apply: bool,
}
/// A committed record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Entry {
    /// A known action that meets every check.
    Known,
    /// A known action the newer build's added check refuses.
    FailsNewCheck,
    /// An action kind the older reader does not know.
    Unknown,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct State {
    log: Vec<Entry>,
    upgraded: bool,
    read: Option<Result<Vec<usize>, ()>>,
    read_newer: Option<Result<Vec<usize>, ()>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Append(Entry),
    Upgrade,
    Open,
    OpenNewer,
}
impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self {
            skip: mode.contains("skip"),
            upgrade: mode.contains("upgrade"),
            check_in_apply: mode.contains("check-in-apply"),
        }
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State::default()]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        if s.log.len() < 2 {
            if !self.upgrade {
                a.extend([Action::Append(Entry::Known), Action::Append(Entry::Unknown)]);
            } else if s.upgraded {
                // The newer writer checks what it builds: it never commits a
                // record its own check refuses.
                a.extend([Action::Append(Entry::Known), Action::Append(Entry::Unknown)]);
            } else {
                a.extend([
                    Action::Append(Entry::Known),
                    Action::Append(Entry::FailsNewCheck),
                ]);
            }
        }
        if self.upgrade && !s.upgraded {
            a.push(Action::Upgrade);
        }
        a.push(Action::Open);
        if self.upgrade {
            a.push(Action::OpenNewer);
        }
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, s: &State, a: Action) -> Option<State> {
        let mut n = s.clone();
        match a {
            Action::Append(entry) => {
                n.log.push(entry);
                n.read = None;
                n.read_newer = None;
            }
            Action::Upgrade => n.upgraded = true,
            Action::Open => {
                n.read = Some(if s.log.contains(&Entry::Unknown) && !self.skip {
                    Err(())
                } else {
                    Ok(s.log
                        .iter()
                        .enumerate()
                        .filter(|(_, e)| **e != Entry::Unknown)
                        .map(|(i, _)| i)
                        .collect())
                });
            }
            Action::OpenNewer => {
                n.read_newer = Some(
                    if self.check_in_apply && s.log.contains(&Entry::FailsNewCheck) {
                        Err(())
                    } else {
                        Ok((0..s.log.len()).collect())
                    },
                );
            }
        }
        (n != *s).then_some(n)
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Append(Entry::Unknown) => {
                "append an action kind the older reader does not know".into()
            }
            Action::Append(Entry::Known) => "append a known action".into(),
            Action::Append(Entry::FailsNewCheck) => {
                "the older writer appends a delete the newer check refuses".into()
            }
            Action::Upgrade => "the newer build takes over writing".into(),
            Action::Open => "the older reader opens the log".into(),
            Action::OpenNewer => "the newer reader opens the log".into(),
        }
    }
    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("I11 compatible replay or refusal", |_, s: &State| {
                s.read.as_ref().is_none_or(|r| {
                    r.as_ref()
                        .map_or(true, |rows| *rows == (0..s.log.len()).collect::<Vec<_>>())
                })
            }),
            Property::sometimes("unknown action refuses dataset", |_, s: &State| {
                s.log.contains(&Entry::Unknown) && s.read == Some(Err(()))
            }),
            Property::always(
                "a newer reader opens every committed log",
                |_, s: &State| s.read_newer != Some(Err(())),
            ),
        ]
    }
}
