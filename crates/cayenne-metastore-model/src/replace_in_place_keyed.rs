// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A compaction committed in place on a table with a primary key, whose deletes
//! name keys: `ReplaceFiles` changes the current snapshot's files while upserts
//! and deletes land, beside the table's protected snapshots.
//!
//! One table, one sequence counter. A row is a key and the sequence that wrote
//! it. The table holds the current snapshot's files, each with the range of
//! sequences it records, the protected snapshots, each with the delete sequence
//! already applied to it (its watermark), and one tombstone per key, the newest.
//! A scan hides a row of the current snapshot when its key has a tombstone, and
//! a row of a protected snapshot when its key has one above the watermark.
//!
//! - An append adds a file with a new key to the current snapshot.
//! - An upsert records a tombstone for its key and publishes the row as a
//!   protected snapshot whose watermark is the upsert's own sequence.
//! - A delete records a tombstone.
//! - A pass captures two or more files of the current snapshot and the
//!   tombstones. Its output holds the rows no captured tombstone hides, and
//!   records the range its inputs span. It lands later: the inputs leave the
//!   snapshot and the output joins it. No tombstone is retired, and nothing
//!   written since the capture refuses it.
//! - A bake merges the oldest protected snapshots, applying every tombstone, and
//!   then prunes the tombstones at or below the newest watermark it merged when
//!   every file of the current snapshot starts above that sequence, and every
//!   protected snapshot it left has a watermark at or above it. The compaction
//!   lock keeps it out of a pass, so it is one step here, taken between passes.
//!
//! The property: after every step a scan sees, for each key, the version the
//! last write of it left, once, or none after a delete.
//!
//! Variants: `no-tombstones-kept` retires the tombstones the pass applied, as a
//! full rewrite does, and brings back a row of a file the pass left.
//! `range-from-landing` records that the output starts above every sequence at
//! its landing, and a bake then prunes the tombstone of a delete that landed
//! during the pass, whose row the output holds. `range-from-capture` records
//! that it starts above every sequence at the capture, which holds: the output
//! already lacks the rows older tombstones hide. The engine records the inputs'
//! range, which is lower and so prunes less: here, never while an output is in
//! the snapshot, so only `range-from-capture` must reach such a prune.
//!
//! Not modelled: the race of two records for one input and the lost answer of a
//! commit, which do not depend on how deletes are named (`replace-in-place`);
//! an input a protected snapshot names, which the action refuses (the actions
//! crate's tests); position deletes on a keyed table, which keep the pass from
//! running; and the full rewrite, which holds the compaction lock too.
use stateright::{Model, Property};

/// The current snapshot's files at the start, each holding one key.
const FILES: u8 = 3;
/// The key an append adds.
const APPENDED_KEY: u8 = 8;

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}

/// A key and the sequence that wrote it.
type Row = (u8, u8);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct File {
    rows: Vec<Row>,
    /// The lowest sequence its manifest row records.
    min_sequence: u8,
    /// Whether a pass wrote it.
    merged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Protected {
    rows: Vec<Row>,
    watermark: u8,
}

/// A pass that captured its inputs and has not landed.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Pass {
    inputs: Vec<File>,
    rows: Vec<Row>,
    /// The table's sequence at the capture.
    captured: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent finite-state protocol witnesses"
)]
pub(crate) struct State {
    sequence: u8,
    files: Vec<File>,
    protected: Vec<Protected>,
    /// The newest delete of each key, by key.
    tombstones: Vec<Row>,
    /// What the writes so far leave visible, by key.
    expected: Vec<Row>,
    pass: Option<Pass>,
    appends: u8,
    upserts: u8,
    deletes: u8,
    passes: u8,
    bakes: u8,
    // Witnesses.
    landed_over_append: bool,
    landed_over_delete_of_its_row: bool,
    landed_beside_protected: bool,
    left_a_hidden_row: bool,
    pruned_after_landing: bool,
    pruned_beside_output: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Append,
    Upsert(u8),
    Delete(u8),
    /// Capture the files whose positions the mask's bits name.
    Capture(u8),
    Land,
    /// Merge the oldest protected snapshots, as many as given.
    Bake(usize),
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }
    fn has(&self, word: &str) -> bool {
        self.mode.contains(word)
    }
    fn tombstone(state: &State, key: u8) -> Option<u8> {
        state
            .tombstones
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, sequence)| *sequence)
    }
    fn record_tombstone(state: &mut State, key: u8) {
        state.tombstones.retain(|(k, _)| *k != key);
        state.tombstones.push((key, state.sequence));
        state.tombstones.sort_unstable();
    }
    fn set_expected(state: &mut State, key: u8, row: Option<Row>) {
        state.expected.retain(|(k, _)| *k != key);
        state.expected.extend(row);
        state.expected.sort_unstable();
    }
    /// The rows of `run` that no tombstone above its watermark hides.
    fn visible_in(state: &State, run: &Protected) -> Vec<Row> {
        run.rows
            .iter()
            .filter(|(key, _)| Self::tombstone(state, *key).is_none_or(|t| t <= run.watermark))
            .copied()
            .collect()
    }
    fn visible(state: &State) -> Vec<Row> {
        let mut rows: Vec<Row> = state
            .files
            .iter()
            .flat_map(|file| &file.rows)
            .filter(|(key, _)| Self::tombstone(state, *key).is_none())
            .copied()
            .collect();
        for run in &state.protected {
            rows.extend(Self::visible_in(state, run));
        }
        rows.sort_unstable();
        rows
    }
    fn land(&self, s: &State, next: &mut State, pass: &Pass) {
        next.pass = None;
        next.files.retain(|file| !pass.inputs.contains(file));
        next.landed_over_append |= s.files.iter().any(|file| file.min_sequence > pass.captured);
        next.landed_over_delete_of_its_row |= pass
            .rows
            .iter()
            .any(|(key, _)| Self::tombstone(s, *key).is_some());
        next.landed_beside_protected |= !s.protected.is_empty();
        next.left_a_hidden_row |= next
            .files
            .iter()
            .flat_map(|file| &file.rows)
            .any(|(key, _)| Self::tombstone(s, *key).is_some_and(|t| t <= pass.captured));
        if !pass.rows.is_empty() {
            let min_sequence = if self.has("range-from-landing") {
                s.sequence + 1
            } else if self.has("range-from-capture") {
                pass.captured + 1
            } else {
                pass.inputs
                    .iter()
                    .map(|file| file.min_sequence)
                    .min()
                    .unwrap_or(0)
            };
            next.files.push(File {
                rows: pass.rows.clone(),
                min_sequence,
                merged: true,
            });
        }
        if self.has("no-tombstones-kept") {
            next.tombstones
                .retain(|(_, sequence)| *sequence > pass.captured);
        }
    }
    fn bake(s: &State, next: &mut State, merged: usize) {
        let (selected, left) = s.protected.split_at(merged);
        let cutoff = selected.iter().map(|run| run.watermark).max().unwrap_or(0);
        let mut rows: Vec<Row> = selected
            .iter()
            .flat_map(|run| Self::visible_in(s, run))
            .collect();
        rows.sort_unstable();
        let applied = s
            .tombstones
            .iter()
            .map(|(_, sequence)| *sequence)
            .fold(cutoff, u8::max);
        next.protected = left.to_vec();
        if !rows.is_empty() {
            next.protected.push(Protected {
                rows,
                watermark: applied,
            });
        }
        let clean = s.files.iter().all(|file| file.min_sequence > cutoff)
            && left.iter().all(|run| run.watermark >= cutoff);
        if clean {
            next.tombstones.retain(|(_, sequence)| *sequence > cutoff);
            let pruned = next.tombstones.len() < s.tombstones.len();
            next.pruned_after_landing |= s.passes > 0 && pruned;
            next.pruned_beside_output |= pruned && next.files.iter().any(|file| file.merged);
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<Self::State> {
        let rows: Vec<Row> = (0..FILES).map(|key| (key, key + 1)).collect();
        vec![State {
            sequence: FILES,
            files: rows
                .iter()
                .map(|row| File {
                    rows: vec![*row],
                    min_sequence: row.1,
                    merged: false,
                })
                .collect(),
            protected: Vec::new(),
            tombstones: Vec::new(),
            expected: rows,
            pass: None,
            appends: 0,
            upserts: 0,
            deletes: 0,
            passes: 0,
            bakes: 0,
            landed_over_append: false,
            landed_over_delete_of_its_row: false,
            landed_beside_protected: false,
            left_a_hidden_row: false,
            pruned_after_landing: false,
            pruned_beside_output: false,
        }]
    }

    fn actions(&self, s: &Self::State, actions: &mut Vec<Self::Action>) {
        if s.appends < 1 {
            actions.push(Action::Append);
        }
        for key in 0..FILES {
            if s.upserts < 2 {
                actions.push(Action::Upsert(key));
            }
            if s.deletes < 2 && s.expected.iter().any(|(k, _)| *k == key) {
                actions.push(Action::Delete(key));
            }
        }
        if s.pass.is_some() {
            actions.push(Action::Land);
            return;
        }
        if s.passes < 2 {
            actions.extend(
                (0..1_u8 << s.files.len())
                    .filter(|mask| mask.count_ones() >= 2)
                    .map(Action::Capture),
            );
        }
        if s.bakes < 2 {
            actions.extend((1..=s.protected.len()).map(Action::Bake));
        }
    }

    fn next_state(&self, s: &Self::State, action: Self::Action) -> Option<Self::State> {
        let mut next = s.clone();
        match action {
            Action::Append => {
                next.sequence += 1;
                next.appends += 1;
                let row = (APPENDED_KEY, next.sequence);
                next.files.push(File {
                    rows: vec![row],
                    min_sequence: next.sequence,
                    merged: false,
                });
                Self::set_expected(&mut next, APPENDED_KEY, Some(row));
            }
            Action::Upsert(key) => {
                next.sequence += 1;
                next.upserts += 1;
                let row = (key, next.sequence);
                Self::record_tombstone(&mut next, key);
                next.protected.push(Protected {
                    rows: vec![row],
                    watermark: next.sequence,
                });
                Self::set_expected(&mut next, key, Some(row));
            }
            Action::Delete(key) => {
                next.sequence += 1;
                next.deletes += 1;
                Self::record_tombstone(&mut next, key);
                Self::set_expected(&mut next, key, None);
            }
            Action::Capture(mask) => {
                let inputs: Vec<File> = s
                    .files
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, file)| file.clone())
                    .collect();
                let mut rows: Vec<Row> = inputs
                    .iter()
                    .flat_map(|file| &file.rows)
                    .filter(|(key, _)| Self::tombstone(s, *key).is_none())
                    .copied()
                    .collect();
                rows.sort_unstable();
                next.pass = Some(Pass {
                    inputs,
                    rows,
                    captured: s.sequence,
                });
            }
            Action::Land => {
                let pass = s.pass.clone()?;
                next.passes += 1;
                self.land(s, &mut next, &pass);
            }
            Action::Bake(merged) => {
                next.bakes += 1;
                Self::bake(s, &mut next, merged);
            }
        }
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Append => "append a file with a new key".into(),
            Action::Upsert(key) => format!("upsert key {key} as a protected snapshot"),
            Action::Delete(key) => format!("delete key {key}"),
            Action::Capture(mask) => {
                format!("a pass captures its inputs (mask {mask:b}) and the tombstones")
            }
            Action::Land => "the pass's ReplaceFiles lands".into(),
            Action::Bake(merged) => {
                format!("a bake merges the {merged} oldest protected snapshots")
            }
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "a scan sees each key's last written version once",
                |_, s: &State| Self::visible(s) == s.expected,
            ),
            Property::sometimes(
                "a pass lands over an append committed after its capture",
                |_, s: &State| s.landed_over_append,
            ),
            Property::sometimes(
                "a pass lands over a delete of a row its output holds",
                |_, s: &State| s.landed_over_delete_of_its_row,
            ),
            Property::sometimes(
                "a pass lands beside a protected snapshot",
                |_, s: &State| s.landed_beside_protected,
            ),
            Property::sometimes(
                "a pass leaves a file whose row a tombstone hides",
                |_, s: &State| s.left_a_hidden_row,
            ),
            Property::sometimes("a bake prunes after a pass landed", |_, s: &State| {
                s.pruned_after_landing
            }),
            Property::sometimes(
                "a bake prunes while the snapshot holds a file a pass wrote",
                |_, s: &State| s.pruned_beside_output,
            ),
        ]
    }
}
