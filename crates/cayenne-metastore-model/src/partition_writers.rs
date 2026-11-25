// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Partition leases sharing one exact-base head. The parent is table 0;
//! source `cdc` partitions 0/1 own child tables 1/2. Files are immutable symbolic
//! rows. Lease acquisition and its head publication are one successful turnover
//! step; lease clocks, object delivery/GC and parent-table writes are outside
//! this graph. The old handle may still issue requests after reassignment.
use stateright::{Model, Property};

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    bound: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Row {
    file: usize,
    seq: usize,
    value: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Table {
    high: usize,
    deleted: usize,
    rows: Vec<Row>,
}
impl Table {
    fn visible(&self) -> Vec<usize> {
        self.rows
            .iter()
            .filter(|r| r.seq > self.deleted)
            .map(|r| r.value)
            .collect()
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Write {
    partition: usize,
    generation: usize,
    lease: usize,
    position: usize,
    delete: usize,
    insert: usize,
    value: Option<usize>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Record {
    Write(Write, bool),
    Position(usize, usize),
    Takeover,
    Compact(Vec<Row>, Vec<Row>, usize),
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Pending {
    base: usize,
    write: Write,
    /// Unknown delivery outcome: resolution must inspect committed records.
    unknown: bool,
    retries: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Writer {
    partition: usize,
    generation: usize,
    lease: usize,
    allocator: usize,
    cursor: usize,
    pending: Option<Pending>,
    /// Position-only publication, used solely by the split-position control.
    position: Option<usize>,
    crashed: bool,
    stopped: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Maintenance {
    base: usize,
    generation: usize,
    inputs: Vec<Row>,
    outputs: Vec<Row>,
    cutoff: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent protocol facts and witnesses"
)]
pub(crate) struct State {
    log: Vec<Record>,
    tables: [Table; 3],
    /// Dataset state, distinct from the head's singleton ingest lease.
    generations: [usize; 2],
    head_lease: usize,
    /// Conditional lease objects leases/writer-<partition>.json.
    holders: [usize; 2],
    positions: [usize; 2],
    applied: [Vec<usize>; 2],
    writers: [Writer; 3],
    maintenance: Option<Maintenance>,
    /// File-set lease generation; one acquisition/plan and one publication.
    maintenance_generation: usize,
    maintenance_done: bool,
    replica: usize,
    replica_rows: [Vec<usize>; 2],
    took_over: bool,
    crashed: bool,
    unknown_used: bool,
    resolved: u8,
    unchanged: bool,
    fenced: bool,
    stale: bool,
    bad_seq: bool,
    replica_read: bool,
    bad_read: bool,
    other_committed: bool,
    commits: [bool; 2],
    publications: usize,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Buffer(usize),
    Publish(usize, bool),
    UnknownNotApplied(usize),
    Resolve(usize),
    Retry(usize),
    Position(usize),
    Crash(usize),
    Restart(usize),
    Takeover,
    Plan,
    Compact,
    RetryMaintenance,
    Follow,
    Serve,
}
/// Independent source interpreter: one key per partition, alternating absolute
/// upserts/deletes. It knows no physical sequence, lease, file or CAS identity.
fn source(partition: usize, position: usize) -> Vec<usize> {
    if (partition + position).is_multiple_of(2) {
        vec![position]
    } else {
        vec![]
    }
}
fn initial_tables() -> [Table; 3] {
    std::array::from_fn(|t| Table {
        high: if t == 1 { 2 } else { 0 },
        deleted: 0,
        rows: if t == 1 {
            vec![Row {
                file: 0,
                seq: 2,
                value: 0,
            }]
        } else {
            vec![]
        },
    })
}
fn committed_positions(log: &[Record]) -> [usize; 2] {
    let mut positions = [0; 2];
    for record in log {
        match record {
            Record::Write(w, true) => positions[w.partition] = w.position,
            Record::Position(partition, position) => positions[*partition] = *position,
            _ => (),
        }
    }
    positions
}
fn mutate(table: &mut Table, w: Write) {
    table.deleted = table.deleted.max(w.delete);
    table.high = table.high.max(w.insert);
    if let Some(value) = w.value {
        table.rows.push(Row {
            file: 10 + w.partition * 100 + w.insert,
            seq: w.insert,
            value,
        });
    }
}
fn compact(table: &mut Table, inputs: &[Row], outputs: &[Row], cutoff: usize) {
    table.rows.retain(|r| !inputs.contains(r));
    table.rows.extend_from_slice(outputs);
    if table.deleted <= cutoff {
        table.deleted = 0;
    }
}
fn replay(log: &[Record]) -> [Table; 3] {
    let mut tables = initial_tables();
    for r in log {
        match r {
            Record::Write(w, _) => mutate(&mut tables[w.partition + 1], *w),
            Record::Compact(inputs, outputs, cutoff) => {
                compact(&mut tables[1], inputs, outputs, *cutoff);
            }
            Record::Position(..) | Record::Takeover => (),
        }
    }
    tables
}
impl Protocol {
    pub(crate) fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            bound,
        }
    }
    fn has(&self, mode: &str) -> bool {
        self.mode.contains(mode)
    }
    fn valid_generation(&self, s: &State, w: Write) -> bool {
        w.lease == s.head_lease
            && (self.has("no-unit-generation") || w.generation >= s.generations[w.partition])
    }
    fn valid_seq(&self, s: &State, w: Write) -> bool {
        let high = if self.has("dataset-seq-rule") {
            s.tables.iter().map(|t| t.high).max().unwrap_or(0)
        } else {
            s.tables[w.partition + 1].high
        };
        w.delete > high
    }
    fn finished(&self, s: &State) -> bool {
        s.positions == [self.bound; 2]
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        vec![State {
            log: vec![],
            tables: initial_tables(),
            generations: [1; 2],
            head_lease: 1,
            holders: [0, 1],
            positions: [0; 2],
            applied: [vec![], vec![]],
            writers: std::array::from_fn(|i| Writer {
                partition: usize::from(i == 1),
                generation: usize::from(i != 2),
                lease: 1,
                allocator: if i == 0 { 2 } else { 0 },
                cursor: 0,
                pending: None,
                position: None,
                crashed: false,
                stopped: i == 2,
            }),
            maintenance: None,
            maintenance_generation: 0,
            maintenance_done: false,
            replica: 0,
            replica_rows: [vec![0], vec![]],
            took_over: false,
            crashed: false,
            unknown_used: false,
            resolved: 0,
            unchanged: false,
            fenced: false,
            stale: false,
            bad_seq: false,
            replica_read: false,
            bad_read: false,
            other_committed: false,
            commits: [false; 2],
            publications: 0,
        }]
    }
    fn actions(&self, s: &State, actions: &mut Vec<Action>) {
        for (i, w) in s.writers.iter().enumerate() {
            if w.crashed {
                actions.push(Action::Restart(i));
                continue;
            }
            if w.stopped {
                continue;
            }
            if !s.crashed {
                actions.push(Action::Crash(i));
            }
            if let Some(p) = &w.pending {
                if p.unknown {
                    actions.push(Action::Resolve(i));
                } else if p.base != s.log.len() {
                    actions.push(Action::Retry(i));
                } else {
                    actions.push(Action::Publish(i, false));
                    if !s.unknown_used {
                        actions.extend([Action::Publish(i, true), Action::UnknownNotApplied(i)]);
                    }
                }
            } else if w.position.is_some() {
                actions.push(Action::Position(i));
            } else if w.cursor < self.bound && s.publications < 2 * self.bound + 2 {
                actions.push(Action::Buffer(i));
            }
        }
        if !s.took_over && !self.finished(s) {
            actions.push(Action::Takeover);
        }
        if s.maintenance_generation == 0 {
            actions.push(Action::Plan);
        }
        if let Some(m) = &s.maintenance {
            actions.push(if m.base == s.log.len() {
                Action::Compact
            } else {
                Action::RetryMaintenance
            });
        }
        if s.replica < s.log.len() {
            actions.push(Action::Follow);
        }
        if !s.replica_read && s.replica > 0 {
            actions.push(Action::Serve);
        }
        crate::prune_for_simulation(self, s, actions);
    }
    fn next_state(&self, state: &State, action: Action) -> Option<State> {
        let mut next = state.clone();
        match action {
            Action::Buffer(instance) => {
                let writer = &mut next.writers[instance];
                let position = writer.cursor + 1;
                writer.allocator = writer
                    .allocator
                    .max(state.tables[writer.partition + 1].high);
                let delete = writer.allocator + 1;
                let value = source(writer.partition, position).first().copied();
                writer.allocator = delete + usize::from(value.is_some());
                writer.pending = Some(Pending {
                    base: state.log.len(),
                    write: Write {
                        partition: writer.partition,
                        generation: writer.generation,
                        lease: writer.lease,
                        position,
                        delete,
                        insert: writer.allocator,
                        value,
                    },
                    unknown: false,
                    retries: 0,
                });
            }
            Action::Publish(instance, unknown) => {
                let pending = state.writers[instance].pending.as_ref()?;
                if pending.base != state.log.len() || pending.unknown {
                    return None;
                }
                let writer = pending.write;
                if !self.valid_generation(state, writer) || !self.valid_seq(state, writer) {
                    next.fenced |= !self.valid_generation(state, writer);
                    next.writers[instance].pending = None;
                    next.writers[instance].stopped = true;
                } else {
                    next.stale |= writer.generation < state.generations[writer.partition];
                    next.bad_seq |= writer.delete <= state.tables[writer.partition + 1].high;
                    mutate(&mut next.tables[writer.partition + 1], writer);
                    next.applied[writer.partition].push(writer.position);
                    let atomic = !self.has("position-separate-commit");
                    next.log.push(Record::Write(writer, atomic));
                    if atomic {
                        next.positions[writer.partition] = writer.position;
                    }
                    next.commits[writer.partition] = true;
                    next.publications += 1;
                    next.unchanged |= pending.retries > 0;
                    next.other_committed |=
                        writer.partition == 1 && state.took_over && pending.retries <= 1;
                    if unknown {
                        next.unknown_used = true;
                        next.writers[instance].pending.as_mut()?.unknown = true;
                    } else {
                        next.writers[instance].pending = None;
                        if atomic {
                            next.writers[instance].cursor = writer.position;
                        }
                        if !atomic {
                            next.writers[instance].position = Some(writer.position);
                        }
                    }
                }
            }
            Action::UnknownNotApplied(instance) => {
                next.unknown_used = true;
                next.writers[instance].pending.as_mut()?.unknown = true;
            }
            Action::Resolve(instance) => {
                let pending = state.writers[instance].pending.as_ref()?;
                if !pending.unknown {
                    return None;
                }
                if state.log.iter().any(
                    |record| matches!(record, Record::Write(writer, _) if *writer == pending.write),
                ) {
                    next.resolved |= 1;
                    next.writers[instance].pending = None;
                    if !self.has("position-separate-commit") {
                        next.writers[instance].cursor = pending.write.position;
                    }
                    if self.has("position-separate-commit") {
                        next.writers[instance].position = Some(pending.write.position);
                    }
                } else {
                    next.resolved |= 2;
                    next.writers[instance].pending.as_mut()?.unknown = false;
                }
            }
            Action::Retry(instance) => {
                let pending = state.writers[instance].pending.as_ref()?;
                if pending.base == state.log.len() || pending.unknown {
                    return None;
                }
                let writer = pending.write;
                let raised = state.log[pending.base..]
                    .iter()
                    .any(|record| matches!(record, Record::Takeover) && writer.partition == 0);
                let touched = state.log[pending.base..].iter().any(|record| match record {
                    Record::Write(other, _) => other.partition == writer.partition,
                    Record::Compact(..) => writer.partition == 0,
                    Record::Position(partition, _) => *partition == writer.partition,
                    Record::Takeover => false,
                });
                if !self.has("retry-without-reading-winner") && (raised || touched) {
                    next.writers[instance].pending = None;
                    if writer.generation < state.generations[writer.partition] {
                        next.fenced = true;
                        next.writers[instance].stopped = true;
                    }
                    // Same-table maintenance requires re-planning. No new source
                    // event is consumed: Buffer uses the committed position.
                } else {
                    // The immutable record, including its sequences, is unchanged.
                    let pending = next.writers[instance].pending.as_mut()?;
                    pending.base = state.log.len();
                    pending.retries += 1;
                }
            }
            Action::Position(instance) => {
                let writer = &mut next.writers[instance];
                let position = writer.position.take()?;
                if writer.generation != state.generations[writer.partition]
                    || writer.lease != state.head_lease
                {
                    writer.stopped = true;
                } else {
                    writer.cursor = position;
                    next.positions[writer.partition] = position;
                    next.log.push(Record::Position(writer.partition, position));
                }
            }
            Action::Crash(instance) => {
                if state.crashed {
                    return None;
                }
                next.crashed = true;
                next.writers[instance].crashed = true;
                next.writers[instance].pending = None;
                next.writers[instance].position = None;
            }
            Action::Restart(instance) => {
                if !state.writers[instance].crashed {
                    return None;
                }
                let writer = &mut next.writers[instance];
                writer.crashed = false;
                writer.stopped = state.holders[writer.partition] != instance;
                // Recovery follows only the committed log; resume the source
                // from (cdc, partition)'state position, never a local read offset.
                next.tables = replay(&state.log);
                writer.allocator = next.tables[writer.partition + 1].high;
                writer.cursor = committed_positions(&state.log)[writer.partition];
            }
            Action::Takeover => {
                if state.took_over {
                    return None;
                }
                next.took_over = true;
                next.holders[0] = 2;
                if self.has("takeover-raises-head-lease") {
                    next.head_lease += 1;
                } else {
                    next.generations[0] += 1;
                }
                next.log.push(Record::Takeover);
                next.writers[2] = Writer {
                    partition: 0,
                    generation: next.generations[0],
                    lease: next.head_lease,
                    allocator: replay(&next.log)[1].high,
                    cursor: committed_positions(&next.log)[0],
                    pending: None,
                    position: None,
                    crashed: false,
                    stopped: false,
                };
            }
            Action::Plan => {
                if state.maintenance_generation != 0 {
                    return None;
                }
                next.maintenance_generation = 1;
                let table = &state.tables[1];
                next.maintenance = Some(Maintenance {
                    base: state.log.len(),
                    generation: 1,
                    inputs: table.rows.clone(),
                    outputs: table
                        .rows
                        .iter()
                        .filter(|record| record.seq > table.deleted)
                        .map(|record| Row {
                            file: 999,
                            ..*record
                        })
                        .collect(),
                    cutoff: table.high,
                });
            }
            Action::RetryMaintenance => {
                let maintenance = state.maintenance.as_ref()?;
                if maintenance.base == state.log.len() {
                    return None;
                }
                if maintenance.generation != state.maintenance_generation
                    || !maintenance
                        .inputs
                        .iter()
                        .all(|record| state.tables[1].rows.contains(record))
                {
                    next.maintenance = None;
                } else {
                    next.maintenance.as_mut()?.base = state.log.len();
                }
            }
            Action::Compact => {
                let maintenance = next.maintenance.take()?;
                if maintenance.base != state.log.len()
                    || maintenance.generation != state.maintenance_generation
                    || !maintenance
                        .inputs
                        .iter()
                        .all(|record| state.tables[1].rows.contains(record))
                {
                    return None;
                }
                // Preserve tail deletes and immutable additions above the captured
                // committed cutoff. Maintenance never draws a new sequence.
                compact(
                    &mut next.tables[1],
                    &maintenance.inputs,
                    &maintenance.outputs,
                    maintenance.cutoff,
                );
                next.log.push(Record::Compact(
                    maintenance.inputs,
                    maintenance.outputs,
                    maintenance.cutoff,
                ));
                next.maintenance_done = true;
            }
            Action::Follow => {
                if state.replica >= state.log.len() {
                    return None;
                }
                next.replica = state.replica + 1;
                let tables = replay(&state.log[..next.replica]);
                next.replica_rows = [tables[1].visible(), tables[2].visible()];
            }
            Action::Serve => {
                next.replica_read = true;
                let tables = replay(&state.log[..state.replica]);
                next.bad_read |= next.replica_rows != [tables[1].visible(), tables[2].visible()];
            }
        }
        (next != *state).then_some(next)
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties: Vec<Property<Self>> = vec![
            Property::always(
                "I10 each partition applies each source change once",
                |_, s: &State| {
                    s.applied
                        .iter()
                        .all(|a| a.iter().enumerate().all(|(i, p)| *p == i + 1))
                },
            ),
            Property::always("I2 committed positions have their data", |_, s: &State| {
                (0..2).all(|p| s.positions[p] <= s.applied[p].len())
            }),
            Property::always(
                "no stale-unit-generation commit accepted",
                |_, s: &State| !s.stale,
            ),
            Property::always("I9 per-table sequence order", |_, s: &State| !s.bad_seq),
            Property::always(
                "live-row multiplicity matches the source",
                |_, s: &State| {
                    (0..2).all(|p| s.tables[p + 1].visible() == source(p, s.applied[p].len()))
                },
            ),
            Property::always("readers see only committed state", |_, s: &State| {
                !s.bad_read
                    && replay(&s.log) == s.tables
                    && committed_positions(&s.log) == s.positions
                    && (0..2).all(|p| {
                        let position = s.log[..s.replica]
                            .iter()
                            .filter_map(|r| match r {
                                Record::Write(w, _) if w.partition == p => Some(w.position),
                                _ => None,
                            })
                            .max()
                            .unwrap_or(0);
                        s.replica_rows[p] == source(p, position)
                    })
            }),
            Property::eventually(
                "all partitions can finish their source prefix",
                |m, s: &State| m.finished(s),
            ),
            Property::sometimes("two partition writers both commit", |_, s: &State| {
                s.commits == [true; 2]
            }),
            Property::sometimes("lost race retried unchanged", |_, s: &State| s.unchanged),
            Property::sometimes("fenced old owner refused", |_, s: &State| {
                s.fenced && s.took_over
            }),
            Property::sometimes("replica reads match", |_, s: &State| {
                s.replica_read && !s.bad_read
            }),
            Property::sometimes(
                "Q commits after P takeover with at most one retry",
                |_, s: &State| s.other_committed,
            ),
            Property::sometimes("unknown CAS resolved from head", |_, s: &State| {
                s.resolved & 1 != 0
            }),
            Property::sometimes("crash restart and source recovery", |_, s: &State| {
                s.crashed && s.writers.iter().all(|w| !w.crashed) && s.positions[0] > 0
            }),
            Property::sometimes("remote maintenance commits", |_, s: &State| {
                s.maintenance_done
            }),
        ];
        properties.push(Property::sometimes(
            "unknown absent CAS resolved from head",
            |_, s: &State| s.resolved & 2 != 0,
        ));
        if self.bound > 1 {
            properties.push(Property::sometimes("replacement resumes committed partition position", |_, s: &State| {
                s.took_over && s.log.iter().any(|r| matches!(r, Record::Write(w, _) if w.partition == 0 && w.generation == 2 && w.position == 2))
                    && s.log.iter().any(|r| matches!(r, Record::Write(w, _) if w.partition == 0 && w.generation == 1 && w.position == 1))
            }));
        }
        properties
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Publish(i, unknown) => format!(
                "instance {i} exact-base CAS{}{}",
                if *unknown { " (response lost)" } else { "" },
                if self.has("position-separate-commit") {
                    ": data only"
                } else {
                    ": data and source position"
                }
            ),
            Action::Takeover => {
                if self.has("takeover-raises-head-lease") {
                    "partition P takeover raises dataset head lease".into()
                } else {
                    "partition P lease reassigned to instance 2; head commit raises only P generation".into()
                }
            }
            _ => format!("{action:?}"),
        }
    }
    fn format_step(&self, before: &State, action: Action) -> Option<String> {
        let s = self.next_state(before, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "head commit {}; singleton lease {}; unit generations {:?}",
                s.log.len(),
                s.head_lease,
                s.generations
            ),
            format!(
                "(cdc, partition) positions {:?}; applied {:?}; table highs {:?}",
                s.positions,
                s.applied,
                s.tables.each_ref().map(|t| t.high)
            ),
            format!(
                "rows {:?}; replica at {} sees {:?}",
                [s.tables[1].visible(), s.tables[2].visible()],
                s.replica,
                s.replica_rows
            ),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let s = path.last_state().clone();
        let boxes = vec![
            (
                format!("DATASET HEAD {}", s.log.len()),
                vec![
                    format!(
                        "lease {}; unit generations {:?}",
                        s.head_lease, s.generations
                    ),
                    format!("positions {:?}; applied {:?}", s.positions, s.applied),
                ],
                Tone::Live,
            ),
            (
                "PARTITION TABLES".into(),
                vec![
                    format!("P {:?}", s.tables[1]),
                    format!("Q {:?}", s.tables[2]),
                ],
                Tone::Live,
            ),
            (
                "REPLICA".into(),
                vec![format!("commit {}: {:?}", s.replica, s.replica_rows)],
                Tone::Actor,
            ),
        ];
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let lane = match action {
                Action::Buffer(i)
                | Action::Publish(i, _)
                | Action::UnknownNotApplied(i)
                | Action::Resolve(i)
                | Action::Retry(i)
                | Action::Position(i)
                | Action::Crash(i)
                | Action::Restart(i) => i,
                Action::Takeover => 2,
                Action::Plan | Action::Compact | Action::RetryMaintenance => 3,
                Action::Follow | Action::Serve => 5,
            };
            let label = format!(
                "{} [head {} -> {}]",
                self.format_action(&action),
                before.log.len(),
                after.log.len()
            );
            events.push(
                Event::on(lane, label)
                    .to(4)
                    .breaking(&crate::explorer::broken(self, &before, &after)),
            );
        }
        Some(state_and_trace(
            &boxes,
            &Timeline {
                lanes: vec![
                    "P owner".into(),
                    "Q owner".into(),
                    "P replacement".into(),
                    "maintainer".into(),
                    "head / leases".into(),
                    "replica".into(),
                ],
                events,
            },
        ))
    }
}
