/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! `partition-logs-registrations*`: partition registrations on the dataset log
//! by executors that write only partitions, beside the dataset log's holder.
//!
//! Instances: `h` is the model's dataset holder H (instance 0): it creates the
//! dataset, holds its writer lease and partition Q (`west`). `a` is P's
//! (`east`) first writer (instance 1), holding P from the start; `b` is the
//! instance that takes P or Q over (instance 2). Each sends its requests
//! through its own `FaultStore`, and every conditional write of the dataset
//! log's head is held there until the trace sends it.
//!
//! | Model action | Real operation |
//! |---|---|
//! | `Plan` | `h` starts its next change, held at its head write: `register(Q)` when the model's record registers Q (its first), otherwise `set_sidecar_value` of the dataset's source position |
//! | `Publish(false)` | deliver `h`'s held head write and answer it; a refused one is answered and `h` rebases and sends again (held), steps down or reads its log back, as the model says |
//! | `Publish(true)` | deliver `h`'s held head write and keep its answer |
//! | `UnknownNotApplied` | drop `h`'s held head write's answer without delivering it |
//! | `ResolveUnknown` | lose the kept answer, so `h` resolves the change from its log |
//! | `Checkpoint` | `h` commits source positions until its log's floor covers the head the model checkpoints (collapsed: the code checkpoints with a head commit of its own) |
//! | `Crash` | abort `h`'s change, fail every later request it sends, drop it |
//! | `Reopen` | open a new `h` (same identity) and read its partitions |
//! | `Start(1)` | none: `a` holds P from the start |
//! | `TakePartition(p)` | `b.hold([p])`: `b` takes p's lease over at once |
//! | `Follow(i)` | registrant `i` starts `register(p)` (it follows the dataset log at once), held at its append; once a registration's task runs, a later `Follow(i)` is its own re-follow after a lost race (collapsed) |
//! | `Append(i)` | deliver registrant `i`'s held append and answer it |
//! | `Decide(i)` | registrant `i`'s `register` returns without appending: it found the partition registered, or the guard refused it |
//! | `TakeDataset` | a head-log writer takes the dataset log over at the next generation (another instance's takeover, through the head log's own `Writer::take_over`) |
//! | `OtherCommit` | that writer commits one record |
//!
//! Collapsed: a registrant's re-follow after a lost race happens at once in
//! the code, not at the model's later `Follow`; where the model's head has
//! moved by then the code's next append is refused once more and resent, and
//! the replay delivers it again (the code's own retry loop). The same holds
//! for `h`'s rebase and resend after a refused head write, and for the resend
//! after a dropped answer, which the code makes at once rather than at the
//! model's `ResolveUnknown`.
//!
//! Not replayed: the model's sequence numbers (`I9`): a holder record here is a
//! source position, which draws none. The holder's checkpoint content is not
//! compared with the model's (the code also checkpoints at its own commits);
//! what a reopen holds is.
//!
//! After every action the dataset log is read from storage alone and folded:
//! each partition's registered writer generation must be the model's
//! (`registered`), each registrant's answer the model's, the holder's outcome
//! the model's, and a reopened holder must hold every registration the log
//! does. Controls check only that last guarantee, and the ones their failures
//! break, from storage alone (see `guarantees`).

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Trace, held_or_done, parent, partition, start, traces};
use crate::object_native_partition_writers_test::{DATASET, Instance, Location, log_state};
use cayenne::MetadataCatalog;
use cayenne::metadata::PartitionMetadata;
use cayenne::metastore::object_native::NativeCatalogConfig;
use cayenne_metastore_model::PartitionRegistrationStep as Step;
use object_store::path::Path;
use object_store_occ::headlog::{HeadLogConfig, Reader, Writer};
use object_store_sim::{Op, fault::Fault};
use tokio::task::JoinHandle;

const P: usize = 0;
const Q: usize = 1;
const A: usize = 1;
const B: usize = 2;

fn config() -> NativeCatalogConfig {
    NativeCatalogConfig {
        log: HeadLogConfig {
            batch_max_records: 1,
            ..HeadLogConfig::default()
        },
        ..NativeCatalogConfig::default()
    }
}

/// A change in flight: its task and its head write held in the store.
struct InFlight<T> {
    task: JoinHandle<cayenne::CatalogResult<T>>,
    held: Option<u64>,
}

struct Registrant {
    instance: Arc<Instance>,
    partition: usize,
    change: Option<InFlight<String>>,
    told: Option<bool>,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "independent facts the replay tracks about its instances"
)]
struct Replay {
    location: Location,
    log: Path,
    head: Path,
    parent: String,
    h: Option<Arc<Instance>>,
    h_change: Option<InFlight<()>>,
    /// `h`'s answer kept after its write landed (`Publish(true)`).
    h_kept: bool,
    h_outcome: Option<Result<(), String>>,
    h_records: u8,
    /// Partitions some instance was told are registered: by its own
    /// registration, or by finding one. Every one must stay registered.
    acknowledged: [bool; 2],
    /// `h`'s change that just finished registered Q.
    h_registers: bool,
    /// `h`'s change finished with this action: its state is its log's.
    h_just_finished: bool,
    registrants: [Option<Registrant>; 3],
    /// The partitions `b` was assigned.
    b_took: [bool; 2],
    /// `a` first followed after P was assigned to `b`, so it never took P's
    /// lease: the code takes a partition's lease at its first registration.
    a_unassigned_first: bool,
    /// `a`'s unassignment from P, waiting for its registration in flight.
    unassigning: Option<JoinHandle<cayenne::CatalogResult<()>>>,
    b: Arc<Instance>,
    a: Arc<Instance>,
    other: Option<Writer>,
    /// Calls the replay made beyond the model's actions, by name.
    collapsed: BTreeMap<&'static str, usize>,
}

fn arm_head(instance: &Instance, head: &Path) {
    let head = head.clone();
    instance
        .requests
        .arm(Op::Cas, move |path: &Path| path == &head, Fault::Hold);
}

fn holder_status(outcome: Option<&Result<(), String>>) -> &'static str {
    match outcome {
        None | Some(Ok(())) => "running",
        Some(Err(error)) if error.contains("is now written by another instance") => "fenced",
        Some(Err(_)) => "unresolved",
    }
}

impl Replay {
    async fn new(local: bool) -> Self {
        let location = Location::new(local);
        let h = Arc::new(start(&location, "h", config()).await);
        h.create_empty().await;
        h.catalog
            .hold_partitions(DATASET, &[partition(Q)])
            .await
            .expect("h holds Q");
        let a = Arc::new(start(&location, "a", config()).await);
        a.catalog
            .hold_partitions(DATASET, &[partition(P)])
            .await
            .expect("a holds P");
        let b = Arc::new(start(&location, "b", config()).await);
        let log = crate::object_native_partition_writers_test::dataset_log(&location).await;
        let parent = parent(&location).await;
        Self {
            head: log.clone().join("head"),
            log,
            parent,
            location,
            h: Some(h),
            h_change: None,
            h_kept: false,
            h_outcome: None,
            h_records: 0,
            acknowledged: [false, false],
            h_registers: false,
            h_just_finished: false,
            registrants: [None, None, None],
            b_took: [false, false],
            a_unassigned_first: false,
            unassigning: None,
            b,
            a,
            other: None,
            collapsed: BTreeMap::new(),
        }
    }

    fn h(&self) -> &Arc<Instance> {
        self.h.as_ref().expect("h is running")
    }

    fn collapse(&mut self, what: &'static str) {
        *self.collapsed.entry(what).or_default() += 1;
    }

    /// Each partition's registrations in the dataset log, from storage, as
    /// the model's generations: 2 for a registration at or above the
    /// generation of `b`'s lease of the partition, 1 otherwise.
    async fn registered(&self) -> [Option<usize>; 2] {
        let state = log_state(&self.location, self.log.clone()).await;
        let found: Vec<(Vec<String>, Option<u64>)> = state
            .tables
            .get(&self.parent)
            .map(|table| {
                table
                    .partitions
                    .values()
                    .map(|p| (p.values.clone(), p.writer_generation))
                    .collect()
            })
            .unwrap_or_default();
        self.registrations_of(&state, found).await
    }

    async fn registrations_of(
        &self,
        state: &cayenne_metastore_actions::DatasetState,
        found: Vec<(Vec<String>, Option<u64>)>,
    ) -> [Option<usize>; 2] {
        let mut out = [None, None];
        for (values, generation) in found {
            let p = usize::from(values != partition(P));
            let b_lease = match self.partition_lease(state, &values).await {
                Some(lease) if lease.holder_identity == "b" => Some(lease.generation),
                _ => None,
            };
            out[p] = Some(match (b_lease, generation) {
                (Some(b), Some(at)) if at >= b => 2,
                _ => 1,
            });
        }
        out
    }

    /// The writer lease of the registered partition `values`, if it has one.
    async fn partition_lease(
        &self,
        state: &cayenne_metastore_actions::DatasetState,
        values: &[String],
    ) -> Option<object_store_occ::lease::LeaseRecord> {
        use object_store::ObjectStoreExt;
        let folder = state
            .tables
            .get(&self.parent)?
            .partitions
            .values()
            .find(|p| p.values == values)?
            .log_folder
            .clone()?;
        let datasets = self.log.as_ref().rsplit_once("/datasets/")?.0;
        let path = Path::from(format!("{datasets}/datasets/{folder}/leases/writer.json"));
        let bytes = self
            .location
            .objects
            .get(&path)
            .await
            .ok()?
            .bytes()
            .await
            .ok()?;
        object_store_occ::lease::LeaseRecord::parse(&bytes)
    }

    async fn reopened(&self) -> [Option<usize>; 2] {
        let partitions: Vec<PartitionMetadata> = self
            .h()
            .catalog
            .get_partitions(&self.parent)
            .await
            .expect("the reopened holder's partitions");
        let state = log_state(&self.location, self.log.clone()).await;
        let generation = |values: &[String]| {
            state.tables.get(&self.parent).and_then(|table| {
                table
                    .partitions
                    .values()
                    .find(|p| p.values == values)
                    .and_then(|p| p.writer_generation)
            })
        };
        let found = partitions
            .into_iter()
            .map(|p| {
                let g = generation(&p.partition_values);
                (p.partition_values, g)
            })
            .collect();
        self.registrations_of(&state, found).await
    }

    /// Deliver `instance`'s held request `id`: `true` when it landed. A refused
    /// request is not answered yet.
    async fn deliver(instance: &Instance, id: u64) -> bool {
        instance.requests.deliver(id).await.is_ok()
    }

    /// Deliver `h`'s held head write until one lands, answering each refused
    /// one so the code resends: the code's own retry where its base is older
    /// than the model's. `Err` when `h` stops sending first.
    async fn h_land(&mut self) -> Result<u64, String> {
        loop {
            let outcome = format!("{:?}", self.h_outcome);
            let change = self
                .h_change
                .as_mut()
                .ok_or_else(|| format!("h has no change in flight: it ended {outcome}"))?;
            let id = change.held.ok_or("h has no head write held")?;
            let h = Arc::clone(self.h.as_ref().ok_or("h is down")?);
            if Self::deliver(&h, id).await {
                return Ok(id);
            }
            arm_head(&h, &self.head);
            h.requests
                .respond_as_stored(id)
                .map_err(|e| e.to_string())?;
            let change = self.h_change.as_mut().ok_or("h has no change in flight")?;
            change.held = held_or_done(&h, Some(id), &change.task).await;
            if change.held.is_none() {
                return Err("h stopped sending before its write landed".into());
            }
            *self.collapsed.entry("h resend").or_default() += 1;
        }
    }

    async fn h_finish(&mut self) {
        if let Some(change) = self.h_change.take() {
            let outcome = tokio::time::timeout(
                crate::object_native_partition_writers_test::WAIT,
                change.task,
            )
            .await
            .expect("h's change finishes")
            .expect("h's task");
            if outcome.is_ok() {
                self.h_just_finished = true;
                if self.h_registers {
                    self.acknowledged[Q] = true;
                }
            }
            self.h_outcome = Some(outcome.map_err(|e| e.to_string()));
        }
    }

    /// After a refused head write is answered: `h` resends (held), or finishes.
    async fn h_after_refusal(&mut self, id: u64) {
        let h = Arc::clone(self.h());
        arm_head(&h, &self.head);
        h.requests
            .respond_as_stored(id)
            .expect("answer h's refused write");
        let change = self.h_change.as_mut().expect("h's change");
        change.held = held_or_done(&h, Some(id), &change.task).await;
        if change.held.is_none() {
            self.h_finish().await;
        }
    }

    /// Deliver registrant `i`'s held append until its task finishes or, when
    /// `land`, one append lands.
    async fn registrant_step(&mut self, i: usize, land: bool) -> Result<(), String> {
        loop {
            let registrant = self.registrants[i].as_mut().ok_or("no registrant")?;
            let Some(change) = registrant.change.as_mut() else {
                return Ok(());
            };
            let instance = Arc::clone(&registrant.instance);
            let Some(id) = change.held else {
                let change = registrant.change.take().ok_or("no change")?;
                let told = change.task.await.map_err(|e| e.to_string())?;
                registrant.told = Some(told.is_ok());
                if told.is_ok() {
                    self.acknowledged[registrant.partition] = true;
                }
                return Ok(());
            };
            let landed = Self::deliver(&instance, id).await;
            if !landed {
                arm_head(&instance, &self.head);
            }
            instance
                .requests
                .respond_as_stored(id)
                .map_err(|e| e.to_string())?;
            change.held = held_or_done(&instance, Some(id), &change.task).await;
            if landed || change.held.is_none() {
                let change = registrant.change.take().ok_or("no change")?;
                let told = change.task.await.map_err(|e| e.to_string())?;
                registrant.told = Some(told.is_ok());
                if told.is_ok() {
                    self.acknowledged[registrant.partition] = true;
                }
                return Ok(());
            }
            if !land {
                // A refused append that the code resends: the model follows again.
                return Ok(());
            }
            self.collapse("registrant resend");
        }
    }

    #[expect(clippy::too_many_lines, reason = "one arm per model action")]
    async fn act(&mut self, action: &str, step: &Step) -> Result<(), String> {
        let (name, argument) = match action.split_once('(') {
            Some((name, rest)) => (name, rest.trim_end_matches(')')),
            None => (action, ""),
        };
        match name {
            "Plan" => {
                let h = Arc::clone(self.h());
                arm_head(&h, &self.head);
                self.h_registers = step.planned_registration;
                let before = h.requests.held_ids().into_iter().max();
                let task = if step.planned_registration {
                    let h = Arc::clone(&h);
                    tokio::spawn(async move {
                        let parent = h.catalog.get_table(DATASET).await?.table_id;
                        h.catalog
                            .add_partition(PartitionMetadata::new_composite(
                                parent,
                                vec!["region".into()],
                                partition(Q),
                                crate::object_native_partition_writers_test::DATA.into(),
                                false,
                            ))
                            .await
                            .map(|_| ())
                    })
                } else {
                    self.h_records += 1;
                    let value = vec![self.h_records];
                    let h = Arc::clone(&h);
                    tokio::spawn(async move {
                        h.catalog.set_sidecar_value("pg/orders", Some(value)).await
                    })
                };
                let held = held_or_done(&h, before, &task).await;
                if held.is_none() {
                    return Err(format!(
                        "h's change sent no head write: {:?}",
                        task.await.map_err(|e| e.to_string())?
                    ));
                }
                self.h_outcome = None;
                self.h_change = Some(InFlight { task, held });
            }
            "Publish" => {
                let lost = argument == "true";
                if step.landed {
                    let id = self.h_land().await?;
                    if lost {
                        self.h_kept = true;
                    } else {
                        self.h()
                            .requests
                            .respond_as_stored(id)
                            .map_err(|e| e.to_string())?;
                        self.h_finish().await;
                    }
                } else {
                    let h = Arc::clone(self.h());
                    let id = self
                        .h_change
                        .as_ref()
                        .and_then(|c| c.held)
                        .ok_or("h has no head write held")?;
                    if Self::deliver(&h, id).await {
                        return Err("h's head write landed where the model's lost its base".into());
                    }
                    self.h_after_refusal(id).await;
                }
            }
            "UnknownNotApplied" => {
                let h = Arc::clone(self.h());
                let change = self.h_change.as_mut().ok_or("h has no change")?;
                let id = change.held.ok_or("h has no head write held")?;
                arm_head(&h, &self.head);
                h.requests.drop_response(id).map_err(|e| e.to_string())?;
                change.held = held_or_done(&h, Some(id), &change.task).await;
                if change.held.is_none() {
                    self.h_finish().await;
                }
            }
            "ResolveUnknown" => {
                let h = Arc::clone(self.h());
                if self.h_kept {
                    self.h_kept = false;
                    let id = self
                        .h_change
                        .as_ref()
                        .and_then(|c| c.held)
                        .ok_or("h kept no answer")?;
                    h.requests.drop_response(id).map_err(|e| e.to_string())?;
                    self.h_finish().await;
                } else if step.holder != "running" || step.pending == Some(false) {
                    // The code resolved the dropped answer at once and resent
                    // its write; the model resolves now, against a head that
                    // moved: the resend is refused.
                    let id = self
                        .h_change
                        .as_ref()
                        .and_then(|c| c.held)
                        .ok_or("h has no resend held")?;
                    if Self::deliver(&h, id).await {
                        if step.holder == "running" {
                            return Err("h's resend landed on a head the model's moved past".into());
                        }
                    } else {
                        self.h_after_refusal(id).await;
                    }
                }
            }
            "Checkpoint" => {
                let h = Arc::clone(self.h());
                h.requests.clear_rules();
                let (reader, _) =
                    Reader::open(Arc::clone(&self.location.objects), self.log.clone())
                        .await
                        .map_err(|e| e.to_string())?;
                let covered = reader.state().head.commit;
                for _ in 0..8 {
                    self.h_records += 1;
                    h.catalog
                        .set_sidecar_value("pg/orders", Some(vec![self.h_records]))
                        .await
                        .map_err(|e| format!("h's checkpointing commit: {e}"))?;
                    self.collapse("checkpoint commit");
                    let (reader, _) =
                        Reader::open(Arc::clone(&self.location.objects), self.log.clone())
                            .await
                            .map_err(|e| e.to_string())?;
                    if reader.state().head.floor >= covered {
                        return Ok(());
                    }
                }
                return Err("h's log published no checkpoint over its head".into());
            }
            "Crash" => {
                if let Some(h) = self.h.take() {
                    for op in [Op::Create, Op::Cas, Op::Put, Op::Delete] {
                        h.requests.fail_while(op, |_| true);
                    }
                    if let Some(change) = self.h_change.take() {
                        change.task.abort();
                        let _ = change.task.await;
                    }
                    self.h_kept = false;
                }
            }
            "Reopen" => {
                if let Some(h) = self.h.take() {
                    // The model reopens a holder that stopped (fenced or reading
                    // its log back); the code's reopen is a new instance.
                    for op in [Op::Create, Op::Cas, Op::Put, Op::Delete] {
                        h.requests.fail_while(op, |_| true);
                    }
                    self.collapse("reopen of a running process");
                }
                let h = Arc::new(start(&self.location, "h", config()).await);
                if !self.b_took[Q] {
                    h.catalog
                        .hold_partitions(DATASET, &[partition(Q)])
                        .await
                        .map_err(|e| e.to_string())?;
                }
                self.h = Some(h);
                self.h_outcome = None;
            }
            "Start" => {
                self.registrants[A] = Some(Registrant {
                    instance: Arc::clone(&self.a),
                    partition: P,
                    change: None,
                    told: None,
                });
            }
            "TakePartition" => {
                let p: usize = argument.parse().map_err(|_| "partition")?;
                // P is assigned to `b` instead, and no longer to `a`. (Q stays
                // assigned to `h`, whose unit stands down once `b` took Q's
                // lease and takes it again only when assigned anew; changing
                // `h`'s assignment would wait for its change in flight.) An
                // assignment change waits for `a`'s registration in flight,
                // which already holds its generation, so it runs beside it.
                if p == P {
                    let a = Arc::clone(&self.a);
                    let unassign =
                        tokio::spawn(async move { a.catalog.hold_partitions(DATASET, &[]).await });
                    let busy = self.registrants[A]
                        .as_ref()
                        .is_some_and(|r| r.change.is_some());
                    if busy {
                        self.unassigning = Some(unassign);
                    } else {
                        unassign
                            .await
                            .map_err(|e| e.to_string())?
                            .map_err(|e| e.to_string())?;
                    }
                }
                self.b
                    .catalog
                    .hold_partitions(DATASET, &[partition(p)])
                    .await
                    .map_err(|e| e.to_string())?;
                self.b_took[p] = true;
                self.registrants[B] = Some(Registrant {
                    instance: Arc::clone(&self.b),
                    partition: p,
                    change: None,
                    told: None,
                });
            }
            "Follow" => {
                let i: usize = argument.parse().map_err(|_| "registrant")?;
                let dataset_head = self.head.clone();
                let registrant = self.registrants[i].as_mut().ok_or("no registrant")?;
                // A registration in flight, or one the code already decided
                // where the model follows again first: its own re-follow.
                if registrant.change.is_some() || registrant.told.is_some() {
                    self.collapse("re-follow");
                    return Ok(());
                }
                let instance = Arc::clone(&registrant.instance);
                arm_head(&instance, &dataset_head);
                let value = PARTITIONS_VALUE[registrant.partition];
                let before = instance.requests.held_ids().into_iter().max();
                if i == A && self.b_took[P] {
                    self.a_unassigned_first = true;
                }
                let task = {
                    let instance = Arc::clone(&instance);
                    tokio::spawn(async move { instance.register(value).await })
                };
                let held = held_or_done(&instance, before, &task).await;
                registrant.change = Some(InFlight { task, held });
            }
            "Append" => {
                let i: usize = argument.parse().map_err(|_| "registrant")?;
                self.registrant_step(i, step.appended.is_some()).await?;
            }
            "Decide" => {
                let i: usize = argument.parse().map_err(|_| "registrant")?;
                self.registrant_step(i, false).await?;
                // A refused append the code resent: deliver until it decides.
                while self.registrants[i]
                    .as_ref()
                    .is_some_and(|r| r.change.is_some())
                {
                    self.collapse("registrant re-follow before deciding");
                    self.registrant_step(i, false).await?;
                }
            }
            "TakeDataset" => {
                let (reader, _) =
                    Reader::open(Arc::clone(&self.location.objects), self.log.clone())
                        .await
                        .map_err(|e| e.to_string())?;
                let lease = reader.state().head.lease;
                self.other = Some(
                    Writer::take_over(
                        Arc::clone(&self.location.objects),
                        self.log.clone(),
                        config().log,
                        lease + 1,
                    )
                    .await
                    .map_err(|e| e.to_string())?,
                );
            }
            "OtherCommit" => {
                use cayenne_metastore_actions::{Action, Kind, Record, proto};
                use prost::Message;
                let writer = self.other.as_mut().ok_or("no other writer")?;
                let record = Record {
                    committed_unix_ms: 0,
                    actions: vec![Action::new(Kind::AdvanceSourcePosition(
                        proto::AdvanceSourcePosition {
                            source: "other".into(),
                            partition: DATASET.into(),
                            position: b"1".to_vec(),
                            clear: false,
                        },
                    ))],
                };
                let attempt = writer
                    .prepare_group(vec![record.encode_to_vec().into()])
                    .await
                    .map_err(|e| e.to_string())?;
                writer.commit(&attempt).await.map_err(|e| e.to_string())?;
            }
            other => return Err(format!("unmapped action {other}")),
        }
        Ok(())
    }

    /// The guarantees every trace keeps on the code, from storage alone and
    /// what the instances were told.
    async fn guarantees(&mut self, action: &str) -> Result<(), String> {
        let registered = self.registered().await;
        // No registration lost: every partition an instance was told is
        // registered stays registered in the log and in a reopened holder.
        for p in [P, Q] {
            if self.acknowledged[p] && registered[p].is_none() {
                return Err(format!(
                    "no registration lost: partition {p} was acknowledged registered and the log, read through its checkpoint, holds {registered:?}"
                ));
            }
        }
        if action == "Reopen" {
            let reopened = self.reopened().await;
            for p in [P, Q] {
                if self.acknowledged[p] && reopened[p].is_none() {
                    return Err(format!(
                        "no registration lost: partition {p} was acknowledged registered and the reopened holder holds {reopened:?}"
                    ));
                }
            }
            if reopened != registered {
                return Err(format!(
                    "the reopened holder holds {reopened:?}, its log {registered:?}"
                ));
            }
        }
        // The holder's state is its log's state at the head it just adopted.
        if std::mem::take(&mut self.h_just_finished) && self.h.is_some() {
            let holder = self.reopened().await;
            if holder != registered {
                return Err(format!(
                    "the holder's state is its log's state at its base: the holder holds {holder:?}, its log {registered:?}"
                ));
            }
        }
        for (i, registrant) in self.registrants.iter().enumerate() {
            let Some(registrant) = registrant else {
                continue;
            };
            let generation = if i == B { 2 } else { 1 };
            // Told registered by a head that registers the partition at a
            // newer generation: a violation for a writer that took the
            // partition's lease (P's first writer, unless it first followed
            // after P moved) or writes it. One that never took the lease is
            // told the partition is registered, by another, harmlessly.
            if registrant.told == Some(true)
                && registered[registrant.partition].is_some_and(|g| g > generation)
                && (registrant
                    .instance
                    .writes(PARTITIONS_VALUE[registrant.partition])
                    || i == A && !self.a_unassigned_first)
            {
                return Err(format!(
                    "no stale owner told its registration holds: registrant {i} was told registered at g{generation}, the log has g{registered:?}"
                ));
            }
        }
        if self.other.is_none() && holder_status(self.h_outcome.as_ref()) == "fenced" {
            return Err(format!(
                "the dataset holder is never fenced by a registration: {:?}",
                self.h_outcome
            ));
        }
        Ok(())
    }

    /// Compare the code with the model's step.
    async fn compare(&self, step: &Step) -> Result<(), String> {
        let registered = self.registered().await;
        if registered != step.registered {
            return Err(format!(
                "registered: the log holds {registered:?}, the model {:?}",
                step.registered
            ));
        }
        if let Some(reopened) = step.reopened {
            let code = self.reopened().await;
            if code != reopened {
                return Err(format!(
                    "reopened: the holder holds {code:?}, the model {reopened:?}"
                ));
            }
        }
        for i in [A, B] {
            let code = self.registrants[i].as_ref().and_then(|r| r.told);
            let model = step.registrants[i].and_then(|(_, _, told)| told);
            // The code may decide at once where the model follows again
            // first: compare once the model decides.
            if code != model && model.is_some() {
                return Err(format!(
                    "registrant {i} was told {code:?}, the model's {model:?}"
                ));
            }
        }
        if self.h_change.is_none() && self.h.is_some() && step.holder != "crashed" {
            let code = holder_status(self.h_outcome.as_ref());
            let model = if step.pending.is_some() {
                "running"
            } else {
                step.holder
            };
            if code != model {
                return Err(format!(
                    "the holder is {code} ({:?}), the model's {model}",
                    self.h_outcome
                ));
            }
        }
        Ok(())
    }
}

const PARTITIONS_VALUE: [&str; 2] = super::PARTITIONS;

/// How a trace's replay ended, beyond its actions replayed.
#[derive(Debug, Default)]
struct Ended {
    collapsed: BTreeMap<&'static str, usize>,
    /// A control's step the code refused, ending the trace.
    refused: Option<String>,
    /// A known difference between the model and the code, after which only
    /// the guarantees are checked.
    diverged: Option<String>,
}

/// Replay `trace` on one lane; `control` checks only the guarantees.
async fn replay(trace: &Trace, local: bool, control: bool) -> Result<Ended, String> {
    let steps = cayenne_metastore_model::partition_registration_steps(&trace.run, &trace.actions)
        .ok_or_else(|| format!("{}: the model does not enable the trace", trace.label()))?;
    let mut replay = Replay::new(local).await;
    let mut ended = Ended::default();
    for (index, (action, step)) in trace.actions.iter().zip(&steps).enumerate() {
        let at = |e: String| format!("{} local={local} step {index} {action}: {e}", trace.label());
        if std::env::var_os("REPLAY_STEPS").is_some() {
            eprintln!("step {index} {action}");
        }
        if let Err(error) = replay.act(action, step).await {
            if control {
                ended.refused = Some(format!("step {index} {action}: {error}"));
                replay.guarantees(action).await.map_err(at)?;
                break;
            }
            return Err(at(error));
        }
        replay.guarantees(action).await.map_err(at)?;
        if !control
            && ended.diverged.is_none()
            && let Err(error) = replay.compare(step).await
        {
            // The model's P writer holds its lease from the start; the
            // code takes it at the first registration, and only while
            // assigned, so a writer unassigned before then is refused
            // where the model lets it append (`stale-owner-registers`).
            let stale = replay.a_unassigned_first
                && replay.registrants[A]
                    .as_ref()
                    .is_some_and(|r| r.told.is_some())
                && !replay.a.writes(PARTITIONS_VALUE[P]);
            // An accepted record followed by another writer's records
            // (the dataset taken over): the model reads its log back, the
            // code applies them and returns, and its next head write is
            // refused as fenced. Both acknowledged the record.
            let taken = replay.other.is_some()
                && step.holder == "unresolved"
                && replay.h_outcome.as_ref().is_some_and(Result::is_ok);
            if stale || taken {
                ended.diverged = Some(format!("step {index} {action}: {error}"));
            } else {
                return Err(at(error));
            }
        }
    }
    ended.collapsed = std::mem::take(&mut replay.collapsed);
    Ok(ended)
}

/// Replay every trace of `text` on both lanes. A `control` file's traces come
/// from a run that breaks the protocol, so the code must keep the guarantees
/// its broken model gives up, and is not compared with that model's state.
async fn replay_file(text: &str, control: bool) {
    let mut failures = Vec::new();
    let mut replayed = 0;
    for trace in traces(text) {
        if std::env::var("REPLAY_ONLY").is_ok_and(|only| !trace.label().contains(&only)) {
            continue;
        }
        for local in [false, true] {
            let replayed_trace = tokio::time::timeout(
                std::time::Duration::from_secs(120),
                replay(&trace, local, control),
            )
            .await
            .unwrap_or_else(|_| Err(format!("{} local={local}: timed out", trace.label())));
            match replayed_trace {
                Ok(ended) => {
                    replayed += 1;
                    eprintln!("replayed {} local={local}: {ended:?}", trace.label());
                }
                Err(error) => failures.push(error),
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert!(
        replayed > 0 || std::env::var_os("REPLAY_ONLY").is_some(),
        "no trace replayed"
    );
}

/// The positive runs: the code does what the model does after every action.
/// `stale-owner-registers` checks a property stronger than the design's on
/// the same protocol, so its witnesses replay as positives too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registrations() {
    for text in [
        include_str!("../traces/partition-logs-registrations.jsonl"),
        include_str!("../traces/partition-logs-registrations-2.jsonl"),
        include_str!("../traces/partition-logs-registrations-dataset-takeover.jsonl"),
        include_str!("../traces/partition-logs-registrations-stale-owner-registers.jsonl"),
    ] {
        replay_file(text, false).await;
    }
}

/// regression test for the accepted-but-overtaken defect (fixed in 4fa5e01974):
/// a holder whose accepted record's answer was lost while a registration
/// overtook it keeps that registration in its state, its checkpoint and its
/// reopen, where the control's model loses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registrations_accepted_without_suffix() {
    replay_file(
        include_str!("../traces/partition-logs-registrations-accepted-without-suffix.jsonl"),
        true,
    )
    .await;
}

/// The other controls: each removes a safeguard of the registration
/// protocol, and the code keeps the guarantee the control's model gives up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registrations_controls() {
    for text in [
        include_str!("../traces/partition-logs-registrations-no-registration-guard.jsonl"),
        include_str!("../traces/partition-logs-registrations-rebase-without-applying.jsonl"),
        include_str!("../traces/partition-logs-registrations-no-rebase.jsonl"),
        include_str!("../traces/partition-logs-registrations-no-conflict-check.jsonl"),
        include_str!(
            "../traces/partition-logs-registrations-any-lost-race-registration-only.jsonl"
        ),
    ] {
        replay_file(text, true).await;
    }
}
