// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Focused finite compositions for state naming, table sequences and retention.
use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    bound: usize,
}
impl Protocol {
    pub(crate) fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound,
        }
    }
    fn has(&self, s: &str) -> bool {
        self.mode.contains(s)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct Physical {
    files: Vec<usize>,
    tombstones: Vec<usize>,
    schema: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct File {
    id: usize,
    key: usize,
    seq: usize,
    min_seq: usize,
    applied: Option<usize>,
    cold: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct State {
    step: usize,
    high: usize,
    physical: Physical,
    named: Vec<(usize, Physical)>,
    checkpoints: Vec<(usize, Physical)>,
    table_high: [usize; 2],
    rows: Vec<(usize, usize, usize, usize)>,
    deletes: Vec<(usize, usize, usize)>,
    oracle: [[Option<usize>; 2]; 2],
    refused: Option<Vec<(usize, usize, bool, usize)>>,
    ranges: Vec<[Option<(usize, usize)>; 2]>,
    files: Vec<File>,
    /// Inline rows `(key, seq)`: rows a small write keeps in the metastore
    /// record. A key delete hides them through its tombstone and leaves them in
    /// place; a flush writes the visible ones into a new file.
    inline: Vec<(usize, usize)>,
    /// No inline row is hidden by a tombstone at or below this sequence: the
    /// rows those tombstones hid left the record.
    settled: usize,
    /// Deletes at or below this sequence are in the writer's deletion index. One
    /// above it is durable only, so a settle does not see it.
    published: usize,
    /// A clear dropped a tombstone above an inline row that stayed inline.
    cleared_past_inline: bool,
    tombstones: Vec<(usize, usize)>,
    expected: [bool; 2],
    floor: usize,
    moved: bool,
    recovered: Option<[bool; 2]>,
    keys: [bool; 2],
    index: Option<(usize, [bool; 2])>,
    checkpoint: Option<(usize, [bool; 2])>,
    records: Vec<(usize, bool)>,
    collected: usize,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Mutation,
    Maintenance,
    Metadata,
    Checkpoint,
    TableRecord(usize, usize, bool),
    Move,
    Both,
    RetryRefused,
    UpsertKey(usize),
    UpsertInline(usize),
    DeleteKey(usize),
    Flush,
    Compact(usize),
    Promote,
    Clear,
    Settle,
    PublishDeletes,
    Reopen,
    Collect,
    SetKey(usize, bool),
    Index,
    Recover,
}
impl Protocol {
    fn state_name(&self, s: &State) -> usize {
        if self.has("no-number") {
            s.high
        } else {
            s.step
        }
    }
    fn clear_covered(&self, n: &mut State, cutoff: usize) {
        let files = &n.files;
        let inline = &n.inline;
        let settled = n.settled;
        let before = n.tombstones.clone();
        n.tombstones.retain(|&(_, d)| {
            d > cutoff
                || files.iter().any(|f| {
                    if self.has("no-cold") && f.cold {
                        return false;
                    }
                    f.min_seq <= d && f.applied.is_none_or(|c| c < d)
                })
                // table.rs::inline_rows_floor: a tombstone may hide an inline
                // row at or below its sequence, unless it is settled.
                || (!self.has("no-inline-floor")
                    && d > settled
                    && inline.iter().any(|&(_, e)| e <= d))
        });
        n.cleared_past_inline |= before
            .iter()
            .any(|t| !n.tombstones.contains(t) && n.inline.iter().any(|&(_, e)| e <= t.1));
    }
    fn identity_actions(&self, s: &State, a: &mut Vec<Action>) {
        if s.step < self.bound {
            a.extend([Action::Mutation, Action::Maintenance, Action::Metadata]);
        }
        if !s
            .checkpoints
            .contains(&(self.state_name(s), s.physical.clone()))
        {
            a.push(Action::Checkpoint);
        }
    }
    fn table_record(&self, s: &State, n: &mut State, operations: &[(usize, usize, bool)]) {
        let mut allocated = s.table_high;
        let mut record = vec![];
        for &(table, key, insert) in operations {
            allocated[table] += 1;
            record.push((table, key, false, allocated[table]));
            if insert {
                allocated[table] += 1;
                record.push((table, key, true, allocated[table]));
            }
        }
        // Compare the complete allocated range against the publication base.
        if record.iter().any(|r| {
            r.3 <= if self.has("no-table-scope") {
                s.high
            } else {
                s.table_high[r.0]
            }
        }) {
            n.refused = Some(record);
            return;
        }
        for &(table, key, insert, seq) in &record {
            if insert {
                n.rows.push((table, key, seq, s.step + 1));
            } else {
                n.deletes.push((table, key, seq));
            }
            n.oracle[table][key] = insert.then_some(s.step + 1);
        }
        n.ranges.push(std::array::from_fn(|table| {
            let mut seqs = record.iter().filter(|r| r.0 == table).map(|r| r.3);
            let lo = seqs.next()?;
            Some((lo, allocated[table]))
        }));
        n.table_high = allocated;
        n.high = *allocated.iter().max().unwrap_or(&0);
        n.step += 1;
    }
    fn coverage_visible(s: &State) -> [bool; 2] {
        std::array::from_fn(|key| {
            s.files
                .iter()
                .any(|f| f.key == key && !s.tombstones.iter().any(|&(k, d)| k == key && d >= f.seq))
                || s.inline
                    .iter()
                    .any(|&(k, e)| k == key && !Self::hidden(s, k, e))
        })
    }
    /// Whether a tombstone hides the row of `key` at `seq`.
    fn hidden(s: &State, key: usize, seq: usize) -> bool {
        s.tombstones.iter().any(|&(k, d)| k == key && d >= seq)
    }
    fn rewrite(s: &State, n: &mut State, mask: usize, cold: bool) {
        for (i, file) in s.files.iter().enumerate() {
            if file.cold == cold && mask & (1 << i) != 0 {
                n.files.retain(|f| f.id != file.id);
                if !s
                    .tombstones
                    .iter()
                    .any(|&(k, d)| k == file.key && d >= file.seq)
                {
                    let mut output = file.clone();
                    output.id = 1000 + s.step * 32 + i;
                    output.applied = Some(s.high);
                    n.files.push(output);
                }
            }
        }
        n.files.sort_by_key(|f| f.id);
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        let mut s = State::default();
        if self.has("identity") {
            s.physical.files = vec![0];
            s.named.push((0, s.physical.clone()));
        } else if self.has("tables") {
            s.high = 4;
            s.table_high = [4, 0];
            s.rows.push((0, 0, 4, 1));
            s.oracle[0][0] = Some(1);
        } else if self.has("coverage") {
            s.high = 2;
            s.expected = [true; 2];
            s.files = vec![
                File {
                    id: 0,
                    key: 0,
                    seq: 1,
                    min_seq: 1,
                    applied: None,
                    cold: false,
                },
                File {
                    id: 1,
                    key: 1,
                    seq: 2,
                    min_seq: 2,
                    applied: None,
                    cold: false,
                },
                File {
                    id: 2,
                    key: 0,
                    seq: 1,
                    min_seq: 1,
                    applied: None,
                    cold: true,
                },
            ];
        }
        if self.has("coverage") {
            let mut warm_key = s.clone();
            s.files.retain(|f| f.id != 0);
            warm_key.files.retain(|f| f.id != 2);
            warm_key.files[1].cold = true;
            vec![s, warm_key]
        } else {
            vec![s]
        }
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        if self.has("identity") {
            self.identity_actions(s, a);
        } else if self.has("tables") {
            if s.step < self.bound && s.refused.is_none() {
                for t in 0..2 {
                    for k in 0..2 {
                        a.extend([
                            Action::TableRecord(t, k, false),
                            Action::TableRecord(t, k, true),
                        ]);
                    }
                }
                a.extend([Action::Move, Action::Both]);
            }
            if s.refused.is_some() {
                a.push(Action::RetryRefused);
            }
        } else if self.has("coverage") {
            if s.step < self.bound {
                for (k, expected) in s.expected.iter().enumerate() {
                    if *expected {
                        a.push(Action::DeleteKey(k));
                    }
                    a.push(Action::UpsertKey(k));
                    if self.has("inline") {
                        a.push(Action::UpsertInline(k));
                    }
                }
                if !s.inline.is_empty() {
                    a.push(Action::Flush);
                    if self.has("settle") && s.settled < s.high {
                        a.push(Action::Settle);
                    }
                }
                if self.has("settle") && s.published < s.high {
                    a.push(Action::PublishDeletes);
                }
                if s.settled > 0 {
                    a.push(Action::Reopen);
                }
                // `rewrite` compacts warm files only, so a mask with a cold bit
                // repeats the successor of the same mask without it.
                let cold = s
                    .files
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.cold)
                    .fold(0, |m, (i, _)| m | 1 << i);
                for mask in (1..1 << s.files.len()).filter(|mask| mask & cold == 0) {
                    a.push(Action::Compact(mask));
                }
                if s.files.iter().any(|f| f.cold) {
                    a.push(Action::Promote);
                }
                if !s.tombstones.is_empty() {
                    a.push(Action::Clear);
                }
            }
        } else if self.has("index") {
            if s.step < self.bound {
                for (k, key) in s.keys.iter().enumerate() {
                    a.push(Action::SetKey(k, !key));
                }
            }
            if s.index.is_none() {
                a.push(Action::Index);
            }
            if s.step > s.floor {
                a.push(Action::Checkpoint);
            }
            if s.floor > s.collected {
                a.push(Action::Collect);
            }
            a.push(Action::Recover);
        }
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, state: &State, action: Action) -> Option<State> {
        let mut next = state.clone();
        match action {
            Action::Mutation => {
                next.high += 2;
                next.physical.files.push(next.step + 1);
                next.physical.tombstones.push(next.high - 1);
                next.step += 1;
            }
            Action::Maintenance => {
                next.physical.files = vec![10 + next.step];
                next.step += 1;
            }
            Action::Metadata => {
                next.physical.schema += 1;
                next.step += 1;
            }
            Action::Checkpoint => {
                if self.has("identity") {
                    next.checkpoints
                        .push((self.state_name(state), state.physical.clone()));
                } else {
                    next.floor = state.step;
                    next.checkpoint = Some((state.step, state.keys));
                    if !self.has("no-refresh") {
                        next.index = Some((state.step, state.keys));
                    }
                }
            }
            Action::TableRecord(t, k, v) => self.table_record(state, &mut next, &[(t, k, v)]),
            Action::Move => {
                self.table_record(state, &mut next, &[(0, 0, false), (1, 0, true)]);
                next.moved |= next.step > state.step;
            }
            Action::Both => self.table_record(state, &mut next, &[(0, 1, true), (1, 1, true)]),
            Action::RetryRefused => {
                return None;
            }
            Action::UpsertKey(k) => {
                next.high += 1;
                next.tombstones.push((k, next.high));
                next.high += 1;
                next.files.push(File {
                    id: 100 + state.step,
                    key: k,
                    seq: next.high,
                    min_seq: next.high,
                    applied: None,
                    cold: false,
                });
                next.expected[k] = true;
                next.step += 1;
            }
            Action::UpsertInline(k) => {
                next.high += 1;
                next.tombstones.push((k, next.high));
                next.high += 1;
                next.inline.push((k, next.high));
                next.expected[k] = true;
                next.step += 1;
            }
            // A key delete only adds the tombstone: it leaves the inline rows it
            // hides in place (on_conflict.rs, `key_vectors_hide_inline_rows`).
            Action::DeleteKey(k) => {
                next.high += 1;
                next.tombstones.push((k, next.high));
                next.expected[k] = false;
                next.step += 1;
            }
            // table.rs::capture_inline_flush: the visible inline rows become a
            // file at a new sequence, and the inline rows are cleared.
            Action::Flush => {
                next.high += 1;
                for (i, &(k, e)) in state.inline.iter().enumerate() {
                    if !Self::hidden(state, k, e) {
                        next.files.push(File {
                            id: 2000 + state.step * 32 + i,
                            key: k,
                            seq: next.high,
                            min_seq: next.high,
                            applied: None,
                            cold: false,
                        });
                    }
                }
                next.inline.clear();
                next.step += 1;
            }
            Action::Compact(mask) => {
                Self::rewrite(state, &mut next, mask, false);
                self.clear_covered(&mut next, state.high);
                next.step += 1;
            }
            Action::Promote => {
                Self::rewrite(state, &mut next, usize::MAX, true);
                next.step += 1;
            }
            Action::Clear => {
                self.clear_covered(&mut next, state.high);
                next.step += 1;
            }
            // table.rs::settle_inline_rows: one commit drops the inline rows the
            // tombstones hide and leaves the visible ones inline.
            Action::Settle => {
                if !self.has("settle-keeps-rows") {
                    next.inline.retain(|&(k, e)| {
                        !state
                            .tombstones
                            .iter()
                            .any(|&(t, d)| t == k && d >= e && d <= state.published)
                    });
                }
                // table.rs: a bake's cutoff is at most its delete fence.
                next.settled = if self.has("settle-unpublished") {
                    state.high
                } else {
                    state.published
                };
                next.step += 1;
            }
            Action::PublishDeletes => next.published = state.high,
            // The index is rebuilt from the durable vectors; the settled sequence
            // is not durable.
            Action::Reopen => {
                next.published = state.high;
                next.settled = 0;
            }
            Action::Collect => {
                next.records.drain(..state.floor - state.collected);
                next.collected = state.floor;
            }
            Action::SetKey(k, v) => {
                next.records.push((k, v));
                next.keys[k] = v;
                next.step += 1;
            }
            Action::Index => {
                next.index = Some(state.checkpoint.unwrap_or((0, [false; 2])));
            }
            Action::Recover => {
                let (base, mut keys) = state.index.or(state.checkpoint).unwrap_or((0, [false; 2]));
                for (i, &(k, v)) in state.records.iter().enumerate() {
                    if i + state.collected >= base {
                        keys[k] = v;
                    }
                }
                next.recovered = Some(keys);
            }
        }
        if self.has("identity") && next.step > state.step {
            next.named
                .push((self.state_name(&next), next.physical.clone()));
        }
        // Recovery is a fresh observation; subsequent mutations invalidate only this observation.
        if !matches!(action, Action::Recover) {
            next.recovered = None;
        }
        (next != *state).then_some(next)
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Mutation => "a mutation adds a file and a tombstone".into(),
            Action::Maintenance => "maintenance rewrites the files into one".into(),
            Action::Metadata => "a metadata change bumps the schema".into(),
            Action::Checkpoint => "write a checkpoint".into(),
            Action::TableRecord(t, k, true) => format!("commit an upsert of t{t}.k{k}"),
            Action::TableRecord(t, k, false) => format!("commit a delete of t{t}.k{k}"),
            Action::Move => "move a key from table 0 to table 1 in one record".into(),
            Action::Both => "write key 1 in both tables in one record".into(),
            Action::RetryRefused => "retry the refused record".into(),
            Action::UpsertKey(k) => format!("upsert key {k} (tombstone, then a new file)"),
            Action::UpsertInline(k) => {
                format!("upsert key {k} inline (tombstone, then an inline row)")
            }
            Action::DeleteKey(k) => format!("delete key {k} (tombstone)"),
            Action::Flush => "flush the visible inline rows into a new file".into(),
            Action::Compact(mask) => format!("compact warm files (selection {mask:b})"),
            Action::Promote => "rewrite every cold file in the cold tier".into(),
            Action::Clear => "clear tombstones every file has applied".into(),
            Action::Settle => "drop the inline rows the published tombstones hide".into(),
            Action::PublishDeletes => "publish the deletes to the deletion index".into(),
            Action::Reopen => "reopen the table".into(),
            Action::Collect => "collect key records below the floor".into(),
            Action::SetKey(k, true) => format!("record key {k} present"),
            Action::SetKey(k, false) => format!("record key {k} absent"),
            Action::Index => "refresh the key index from the checkpoint".into(),
            Action::Recover => "recover the key set from index plus records".into(),
        }
    }
    fn format_step(&self, last_state: &State, action: Action) -> Option<String> {
        let s = self.next_state(last_state, action)?;
        let mut lines = vec![format!("step {}, high seq {}", s.step, s.high)];
        if self.has("identity") {
            lines.push(format!(
                "physical state: files {:?}, tombstones {:?}, schema {}",
                s.physical.files, s.physical.tombstones, s.physical.schema
            ));
            lines.push(format!(
                "named states: {}",
                s.named
                    .iter()
                    .map(|(n, _)| n.to_string())
                    .collect::<Vec<_>>()
                    .join(" ")
            ));
            lines.push(format!(
                "checkpoints: {}",
                s.checkpoints
                    .iter()
                    .map(|(n, _)| n.to_string())
                    .collect::<Vec<_>>()
                    .join(" ")
            ));
        }
        if !s.rows.is_empty() || s.table_high != [0, 0] {
            lines.push(format!(
                "table high seq: t0 {}, t1 {}",
                s.table_high[0], s.table_high[1]
            ));
            for (t, k, seq, v) in &s.rows {
                lines.push(format!("  row t{t}.k{k} = v{v} seq {seq}"));
            }
            for (t, k, d) in &s.deletes {
                lines.push(format!("  delete t{t}.k{k} at or below seq {d}"));
            }
            lines.push(format!("source says: {:?}", s.oracle));
        }
        if !s.files.is_empty() || !s.tombstones.is_empty() {
            for f in &s.files {
                lines.push(format!(
                    "  file #{} k{} seq {} min {} applied {:?}{}",
                    f.id,
                    f.key,
                    f.seq,
                    f.min_seq,
                    f.applied,
                    if f.cold { " cold" } else { " warm" }
                ));
            }
            for (k, d) in &s.tombstones {
                lines.push(format!("  tombstone k{k} at or below seq {d}"));
            }
            for (k, e) in &s.inline {
                lines.push(format!("  inline row k{k} seq {e}"));
            }
            lines.push(format!(
                "deletes published through seq {}; inline rows settled through seq {}",
                s.published, s.settled
            ));
            lines.push(format!("expected keys present: {:?}", s.expected));
        }
        if s.checkpoint.is_some() || !s.records.is_empty() {
            lines.push(format!(
                "keys {:?}; floor {}; key records {:?} (collected through {})",
                s.keys, s.floor, s.records, s.collected
            ));
            lines.push(format!(
                "checkpoint {:?}; index {:?}; recovered {:?}",
                s.checkpoint, s.index, s.recovered
            ));
        }
        Some(crate::explorer::summary(&lines))
    }
    fn properties(&self) -> Vec<Property<Self>> {
        if self.has("identity") {
            vec![
                Property::always("state name determines physical state", |_, s: &State| {
                    s.named
                        .iter()
                        .all(|(v, p)| s.named.iter().all(|(w, q)| v != w || p == q))
                }),
                Property::always(
                    "state name determines live files and tombstones",
                    |_, s: &State| {
                        s.named.iter().all(|(v, p)| {
                            s.named.iter().all(|(w, q)| {
                                v != w || (p.files == q.files && p.tombstones == q.tombstones)
                            })
                        })
                    },
                ),
                Property::always("I8 checkpoint name determines contents", |_, s: &State| {
                    s.checkpoints
                        .iter()
                        .all(|(v, p)| s.checkpoints.iter().all(|(w, q)| v != w || p == q))
                }),
            ]
        } else if self.has("tables") {
            vec![
                Property::always("at most one live row per table key", |_, s: &State| {
                    (0..2).all(|t| {
                        (0..2).all(|k| {
                            s.rows
                                .iter()
                                .filter(|&&(a, b, q, _)| {
                                    a == t
                                        && b == k
                                        && !s
                                            .deletes
                                            .iter()
                                            .any(|&(c, d, r)| c == t && d == k && r >= q)
                                })
                                .count()
                                <= 1
                        })
                    })
                }),
                Property::always(
                    "per-table allocated record never refused",
                    |_, s: &State| s.refused.is_none(),
                ),
                Property::always("I9 tables equal serial oracle", |_, s: &State| {
                    (0..2).all(|t| {
                        (0..2).all(|k| {
                            let visible = s
                                .rows
                                .iter()
                                .filter(|&&(a, b, q, _)| {
                                    a == t
                                        && b == k
                                        && !s
                                            .deletes
                                            .iter()
                                            .any(|&(c, d, r)| c == t && d == k && r >= q)
                                })
                                .max_by_key(|r| r.2)
                                .map(|r| r.3);
                            visible == s.oracle[t][k]
                        })
                    })
                }),
                Property::always("per-table record ranges increase", |_, s: &State| {
                    let mut high = [4, 0];
                    for ranges in &s.ranges {
                        for t in 0..2 {
                            if let Some((lo, hi)) = ranges[t] {
                                if lo <= high[t] || lo > hi {
                                    return false;
                                }
                                high[t] = hi;
                            }
                        }
                    }
                    high == s.table_high
                }),
                Property::sometimes("key move committed", |_, s: &State| {
                    s.moved && s.oracle[0][0].is_none() && s.oracle[1][0].is_some()
                }),
                Property::sometimes("both tables touched", |_, s: &State| {
                    s.oracle[0][1].is_some() && s.oracle[1][1].is_some()
                }),
            ]
        } else if self.has("coverage") {
            let mut properties = vec![
                Property::always("at most one live row per table key", |_, s: &State| {
                    (0..2).all(|key| {
                        s.files
                            .iter()
                            .filter(|f| {
                                f.key == key
                                    && !s.tombstones.iter().any(|&(k, d)| k == key && d >= f.seq)
                            })
                            .count()
                            + s.inline
                                .iter()
                                .filter(|&&(k, e)| k == key && !Self::hidden(s, k, e))
                                .count()
                            <= 1
                    })
                }),
                Property::always("I9 coverage equals serial oracle", |_, s: &State| {
                    Self::coverage_visible(s) == s.expected
                }),
                Property::always("I9 cold file obeys logical deletion", |_, s: &State| {
                    s.expected[0]
                        || !s.files.iter().any(|f| {
                            f.cold
                                && f.key == 0
                                && !s
                                    .tombstones
                                    .iter()
                                    .any(|&(key, seq)| key == 0 && seq >= f.seq)
                        })
                }),
                Property::sometimes("cold promotion completes", |_, s: &State| {
                    !s.files.iter().any(|f| f.cold)
                }),
            ];
            if self.has("settle") {
                properties.push(Property::sometimes(
                    "tombstones above an inline row cleared",
                    |_, s: &State| s.cleared_past_inline && !s.inline.is_empty(),
                ));
            }
            properties
        } else {
            vec![
                Property::always(
                    "checkpoint index reference aligned",
                    |model, state: &State| {
                        model.has("no-refresh")
                            || state.index.is_none_or(|(base, _)| base == state.floor)
                    },
                ),
                Property::always("I8 recovered index equals full key set", |_, s: &State| {
                    s.recovered.is_none_or(|k| k == s.keys)
                }),
            ]
        }
    }
}

#[cfg(test)]
mod explorer_tests {
    use super::{Action, Protocol};
    use stateright::Model;

    /// Rows are `(table, key, sequence, value)`; the step text names each
    /// field as the oracle does.
    #[test]
    fn table_row_shows_its_value_and_sequence() {
        let model = Protocol::new("tables-design", 3);
        let init = model.init_states().remove(0);
        let text = model
            .format_step(&init, Action::TableRecord(1, 0, true))
            .expect("enabled step");
        assert!(text.contains("  row t1.k0 = v1 seq 2\n"), "{text}");
    }
}
