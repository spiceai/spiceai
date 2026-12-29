// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A single local ingest log, two staged records and a delayed publication.
//! Each synced record represents one export. A declaration can be retried
//! under a new slice after the first send has reached the publisher. The
//! commit reply is deliberately absent. Recovery has only the durable log
//! and the checkpoint published with the rows.

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: &'static str,
    bound: usize,
}

impl Protocol {
    pub fn new(mode: &'static str, bound: usize) -> Self {
        Self { mode, bound }
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub struct State {
    // Durable state. A record's id is its one-based position.
    synced: usize,
    rows: Vec<usize>,
    checkpoint: usize,
    marked: bool,
    // Receiver state is lost on restart. A send can outlive its receiver.
    ready: bool,
    visible: usize,
    replayed: bool,
    follower: bool,
    sent: Option<(usize, usize)>,
    retry: Option<(usize, usize)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Open,
    Inspect,
    SyncAndAcknowledge,
    Send,
    Retry,
    DeliverOriginal,
    DeliverRetry,
    Restart,
    Close,
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State::default()]
    }

    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        // Once the prefix invariant fails, further publications cannot repair it.
        if !s.rows.iter().copied().eq(1..=s.checkpoint) {
            return;
        }
        if s.follower {
            // Only the writer opens for append. Pending sends from before
            // the crash can still commit while the follower is reading.
            actions.push(Action::Open);
            actions.push(Action::Restart);
        } else if s.ready {
            if s.synced < self.bound {
                actions.push(Action::SyncAndAcknowledge);
            }
            if s.checkpoint < s.synced && s.sent.is_none() {
                actions.push(Action::Send);
            }
            if s.sent.is_some() && s.retry.is_none() && s.checkpoint < s.synced {
                actions.push(Action::Retry);
            }
            actions.push(Action::Restart);
            if s.checkpoint == s.synced || self.mode == "early-downgrade" {
                actions.push(Action::Close);
            }
        } else {
            actions.push(Action::Open);
            if s.marked {
                actions.push(Action::Inspect);
            }
        }
        if s.sent.is_some() {
            actions.push(Action::DeliverOriginal);
        }
        if s.retry.is_some() {
            actions.push(Action::DeliverRetry);
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut s = last.clone();
        match action {
            Action::Inspect => {
                s.visible = s.synced;
                s.follower = true;
                s.ready = true;
            }
            Action::Open => {
                s.follower = false;
                s.replayed = s.synced > s.checkpoint;
                s.marked = true;
                s.visible = s.synced;
                s.ready = true;
            }
            Action::SyncAndAcknowledge => {
                s.synced += 1;
                s.visible = s.synced;
            }
            Action::Send => s.sent = Some((s.checkpoint, s.checkpoint + 1)),
            Action::Retry => {
                // A later stage failed with an earlier send still unresolved.
                // Rebatch one record at a time from the observed checkpoint.
                s.retry = Some((
                    s.checkpoint,
                    if self.mode == "unordered-retry" {
                        s.synced
                    } else {
                        s.checkpoint + 1
                    },
                ));
            }
            Action::DeliverOriginal | Action::DeliverRetry => {
                let (after, record) = if matches!(action, Action::DeliverOriginal) {
                    s.sent.take()?
                } else {
                    s.retry.take()?
                };
                // The compare and publication are a single conditional commit.
                // The unordered control counts the last id as the end of a
                // range that started at the observed checkpoint.
                if after == s.checkpoint || self.mode == "stale-retry" {
                    s.rows.push(record);
                    s.checkpoint = record;
                }
            }
            Action::Restart | Action::Close => {
                s.replayed = false;
                s.follower = false;
                s.visible = 0;
                s.ready = matches!(action, Action::Restart) && self.mode == "early-ready";
                if matches!(action, Action::Close) {
                    s.marked = false;
                }
            }
        }
        Some(s)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("checkpoint covers the exact log prefix", |_, s: &State| {
                s.rows.iter().copied().eq(1..=s.checkpoint)
            }),
            Property::always(
                "ready reads include acknowledged records",
                |_, s: &State| !s.ready || s.visible.max(s.checkpoint) == s.synced,
            ),
            Property::always("downgrade requires a drained log", |_, s: &State| {
                s.marked || s.checkpoint == s.synced
            }),
            Property::sometimes("an unresolved send races a retry", |_, s: &State| {
                s.sent.is_some() && s.retry.is_some()
            }),
            Property::sometimes(
                "a follower sees the suffix before takeover",
                |_, s: &State| {
                    s.follower && s.ready && s.visible > s.checkpoint && s.sent.is_some()
                },
            ),
            Property::sometimes("a restart replays a pending suffix", |_, s: &State| {
                s.replayed && s.ready && s.visible > s.checkpoint
            }),
        ]
    }
}
