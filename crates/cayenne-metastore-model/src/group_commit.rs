// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Concurrent inline writes to one table, committed together by the writer.
//!
//! Each write upserts the same key. It applies its change to the writer's
//! buffered catalog state in the order writes are made, which gives it the next
//! inline sequence number: it replaces the inline entry the previous write
//! left and adds its own. Before the change it holds the entry it replaces as
//! readers saw it, so readers keep seeing that entry until the write's own
//! publish. One flight at a time commits every buffered write not yet in a
//! flight, as one record; a flight is accepted or fails, and a failure fails
//! every buffered write, which releases its hold and leaves the committed
//! state as it was. A committed write publishes: it releases its hold and
//! advances the visibility watermark to its sequence number.
//!
//! A reader takes the committed catalog state, serves each held entry as the
//! first unpublished write holding it found it, restores held entries the
//! state no longer lists, and shows the entries at or below the watermark.
//!
//! Modes: `ordered` is the design: a write publishes once every earlier write
//! has published or failed. `unordered` lets a committed write publish as
//! soon as its flight is accepted; it must find a reader that sees the key
//! twice. `buffered-reads` lets readers take the buffered catalog state
//! instead of the committed one; the watermark and the holds alone keep inline
//! rows correct, so it holds (the committed state is still needed for catalog
//! state the watermark does not cover, such as data files).

use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub struct Protocol {
    mode: String,
    /// How many writes run.
    bound: u8,
}

/// Where one write is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Write {
    /// Its change is in the buffered state and its hold is taken.
    Buffered,
    /// A flight carries it.
    Flying,
    /// Its flight was accepted.
    Committed,
    /// It published: its hold is released and the watermark passed it.
    Published,
    /// Its flight failed, or it was buffered when a flight failed.
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct State {
    /// Write `i` has sequence number `i + 1`; sequence 0 is the key's first
    /// row, committed and published before the writes start.
    writes: Vec<Write>,
    /// The sequence number of the entry the committed state lists for the key.
    committed: u8,
    /// The sequence number of the entry the buffered state lists for the key.
    buffered: u8,
    /// For each write still holding: the sequence number of the entry it
    /// replaced, in the order the writes were made.
    holds: Vec<(u8, u8)>,
    /// The visibility watermark.
    watermark: u8,
    /// Whether a flight failed; at most one does.
    failed: bool,
    /// Witness: a flight carried more than one write.
    grouped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// The next write applies its change to the buffered state.
    Buffer,
    /// A flight takes every buffered write.
    Begin,
    /// The flight is accepted.
    Accept,
    /// The flight fails.
    Fail,
    /// A committed write publishes.
    Publish(u8),
}

impl Protocol {
    #[must_use]
    pub fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound: u8::try_from(bound).unwrap_or(u8::MAX),
        }
    }
    fn mode(&self, name: &str) -> bool {
        self.mode == name
    }

    /// The sequence numbers of the key's entries a reader sees.
    fn read(&self, state: &State) -> Vec<u8> {
        let listed = if self.mode("buffered-reads") {
            state.buffered
        } else {
            state.committed
        };
        // The first unpublished write holding an entry decides how readers
        // see it; an entry the state lists is served as that version (the
        // same entry: a hold keeps the entry as it was), and one it no longer
        // lists is restored.
        let mut entries = vec![listed];
        for &(_, replaced) in &state.holds {
            if !entries.contains(&replaced) {
                entries.push(replaced);
            }
        }
        entries.retain(|&seq| seq <= state.watermark);
        entries.sort_unstable();
        entries
    }

    /// Whether every write before `index` has published or failed.
    fn earlier_ended(state: &State, index: usize) -> bool {
        state.writes[..index]
            .iter()
            .all(|w| matches!(w, Write::Published | Write::Failed))
    }
}

const ONE_ROW: &str = "a reader sees the key exactly once";
const COMMITTED_ONLY: &str = "a reader sees only committed writes";

fn committed(state: &State, seq: u8) -> bool {
    seq == 0
        || matches!(
            state.writes[usize::from(seq) - 1],
            Write::Committed | Write::Published
        )
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            writes: vec![],
            committed: 0,
            buffered: 0,
            holds: vec![],
            watermark: 0,
            failed: false,
            grouped: false,
        }]
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        if state.writes.len() < usize::from(self.bound) {
            actions.push(Action::Buffer);
        }
        let flying = state.writes.contains(&Write::Flying);
        if !flying && state.writes.contains(&Write::Buffered) {
            actions.push(Action::Begin);
        }
        if flying {
            actions.push(Action::Accept);
            if !state.failed {
                actions.push(Action::Fail);
            }
        }
        for (index, write) in state.writes.iter().enumerate() {
            if *write == Write::Committed
                && (self.mode("unordered") || Self::earlier_ended(state, index))
            {
                actions.push(Action::Publish(u8::try_from(index).unwrap_or(u8::MAX)));
            }
        }
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        let mut state = last.clone();
        match action {
            Action::Buffer => {
                let seq = u8::try_from(state.writes.len() + 1).ok()?;
                // The write reads the key through the writer view (the
                // buffered state) and replaces the entry it finds there.
                state.holds.push((seq, state.buffered));
                state.buffered = seq;
                state.writes.push(Write::Buffered);
            }
            Action::Begin => {
                let mut carried = 0;
                for write in &mut state.writes {
                    if *write == Write::Buffered {
                        *write = Write::Flying;
                        carried += 1;
                    }
                }
                state.grouped |= carried > 1;
            }
            Action::Accept => {
                for (index, write) in state.writes.iter_mut().enumerate() {
                    if *write == Write::Flying {
                        *write = Write::Committed;
                        state.committed = u8::try_from(index + 1).ok()?;
                    }
                }
            }
            Action::Fail => {
                // Fail closed: every write not committed fails, and the
                // buffered state returns to the committed one.
                state.failed = true;
                for (index, write) in state.writes.iter_mut().enumerate() {
                    if matches!(write, Write::Flying | Write::Buffered) {
                        *write = Write::Failed;
                        let seq = u8::try_from(index + 1).ok()?;
                        state.holds.retain(|&(holder, _)| holder != seq);
                    }
                }
                state.buffered = state.committed;
            }
            Action::Publish(index) => {
                let seq = index + 1;
                *state.writes.get_mut(usize::from(index))? = Write::Published;
                state.holds.retain(|&(holder, _)| holder != seq);
                state.watermark = state.watermark.max(seq);
            }
        }
        Some(state)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(ONE_ROW, |model: &Self, s: &State| model.read(s).len() == 1),
            Property::always(COMMITTED_ONLY, |model: &Self, s: &State| {
                model.read(s).iter().all(|&seq| committed(s, seq))
            }),
            Property::sometimes("a flight carries several writes", |_, s: &State| s.grouped),
            Property::sometimes("every write publishes", |model: &Self, s: &State| {
                s.writes.len() == usize::from(model.bound)
                    && s.writes.iter().all(|w| *w == Write::Published)
            }),
            Property::sometimes(
                "a failed flight's writes leave the key as it was",
                |_, s: &State| {
                    s.failed
                        && s.writes
                            .iter()
                            .all(|w| matches!(w, Write::Published | Write::Failed))
                },
            ),
        ]
    }
}
