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

//! `partition-logs-takeover-txn*` (F1): a write across partition logs whose
//! participant is taken over mid-transaction.
//!
//! Instances: `c` is the coordinator (instance 0), holding P (`east`) and Q
//! (`west`); `x` takes P over (instance 1); `y` takes Q over once `c` crashed
//! (instance 2). `c` overwrites both partitions in one write
//! (`commit_overwrites`), which commits through a transaction; every request
//! of that transaction is held in `c`'s `FaultStore` until the trace sends it.
//!
//! | Model action | Real operation |
//! |---|---|
//! | `Intent` | deliver and answer `c`'s create of the intent |
//! | `Prepare(p)` | deliver and answer `c`'s head write of the `Prepare` on p's log |
//! | `Decide` | deliver and answer `c`'s create-if-absent of the decision |
//! | `CoordinatorResolve(p)` | deliver and answer `c`'s head write of the `Resolve` on p's log |
//! | `RemoveIntent`, `RemoveDecision` | deliver and answer `c`'s delete of each |
//! | `CoordinatorCrash` | abort `c`'s write, fail everything it sends, drop it |
//! | `CoordinatorRestart` | open a new `c` (same identity) and hold the partitions still assigned to it; its takeover runs the takeover resolution |
//! | `RecoverAtOpen` | none: collapsed into `CoordinatorRestart` (the open's recovery and the restart's takeover run there) |
//! | `Takeover(p)` | the new holder's `hold_partitions([p])`, with its create of an abort decision held |
//! | `ResolveAtTakeover(p)` | deliver and answer that create, and let the takeover finish: it applies the one outcome it reads back |
//! | `Serve` | a fresh replica reads both partitions: all of the write or none of it |
//! | `ReadHead`, `ReadDecision`, `ReadIntent`, `Close` | none: the replica's follow does them at `Serve` |
//!
//! Collapsed: where the decision is recorded before the takeover reads it, the
//! takeover's `Resolve` lands within `Takeover`, not at `ResolveAtTakeover`;
//! only the new holder writes that log, so only a reader's head read in
//! between could tell, and the replica reads at `Serve`.
//!
//! Not replayed: `HolderResolve`, `HolderAbort` and `ReadLease` belong to
//! candidate designs (i) and (ii) the code did not ship; their schedules run
//! without them. `Deadline` is not replayed: the code's coordinator decides
//! by wall clock and records a commit whenever the store answers in time,
//! where the model's aborts after the deadline. `HolderScan` is in
//! `holder-reads` runs only, which this replay does not take.
//!
//! The code is compared with the shipped fix's model
//! (`partition-logs-takeover-txn-holder-aborts-at-takeover`, with or without
//! `-coordinator-crash`) stepped through the same schedule: after every
//! action, each partition log's `Prepare` and `Resolve` records (read from
//! storage alone) and the decision object must be the model's. Every trace,
//! of whichever run, keeps from storage alone: one outcome (every `Resolve`
//! is the decision), and a replica serves all of the write or none of it.
//! Then the replay runs the trace to its end (it sends what is still held,
//! restarts a crashed coordinator that holds a partition, and finishes the
//! takeovers) and requires progress: no log holds the transaction prepared,
//! each partition's holder commits to it, and a replica serves both
//! partitions as the one outcome says. The `current` runs' traces end in a
//! partition that never accepts a write again on the code before the fix;
//! here they must not.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{Trace, start, traces};
use crate::object_native_partition_writers_test::{
    DATASET, EAST, Instance, Location, WAIT, WEST, data, served, values,
};
use cayenne::MetadataCatalog;
use cayenne::metastore::object_native::{NativeCatalogConfig, OverwriteCommit};
use cayenne_metastore_actions::{Kind, Record};
use cayenne_metastore_model::PartitionTakeoverTxnStep as Step;
use futures::TryStreamExt;
use object_store::{ObjectStoreExt, path::Path};
use object_store_sim::{Op, fault::Fault};
use prost::Message;
use tokio::task::JoinHandle;

const P: usize = 0;
const Q: usize = 1;
const VALUES: [&str; 2] = [EAST, WEST];
/// The rows the transaction writes to each partition, and the rows before.
const NEW: [&[i64]; 2] = [&[10, 11], &[20]];
const OLD: [&[i64]; 2] = [&[1], &[2]];

fn config() -> NativeCatalogConfig {
    NativeCatalogConfig::default()
}

/// What a partition log holds of the transaction, from storage alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LogView {
    prepared: bool,
    resolved: Option<bool>,
}

/// A takeover in flight: its task, and its decision create held.
type Takeover = (JoinHandle<cayenne::CatalogResult<()>>, Option<u64>);

struct Replay {
    location: Location,
    heads: [Path; 2],
    c: Option<Arc<Instance>>,
    c_write: Option<JoinHandle<cayenne::CatalogResult<()>>>,
    c_crashed: bool,
    c_restarted: bool,
    /// The instance holding each partition now: 0 `c`, 1 `x`, 2 `y`.
    holder: [usize; 2],
    holders: [Arc<Instance>; 2],
    /// Each takeover in flight, by partition: its task, and its decision
    /// create held.
    takeovers: [Option<Takeover>; 2],
    /// Requests already handled, by instance identity.
    used: BTreeMap<&'static str, BTreeSet<u64>>,
    collapsed: BTreeMap<&'static str, usize>,
}

fn arm(instance: &Instance, op: Op, predicate: impl Fn(&Path) -> bool + Send + Sync + 'static) {
    instance.requests.arm(op, predicate, Fault::Hold);
}

impl Replay {
    /// With `late`, the new holders open their catalogs before the partitions
    /// are registered, so a takeover is the first open of the partition's log.
    async fn new(local: bool, late: bool) -> Self {
        let location = Location::new(local);
        let c = Arc::new(start(&location, "c", config()).await);
        let (x, y) = if late {
            c.create_empty().await;
            c.hold(&[EAST, WEST]).await.expect("c holds both");
            let x = Arc::new(start(&location, "x", config()).await);
            let y = Arc::new(start(&location, "y", config()).await);
            for value in [EAST, WEST] {
                c.register(value).await.expect("c registers the partition");
            }
            (x, y)
        } else {
            c.create(&[EAST, WEST]).await;
            (
                Arc::new(start(&location, "x", config()).await),
                Arc::new(start(&location, "y", config()).await),
            )
        };
        for p in [P, Q] {
            c.commit(VALUES[p], OLD[p], None)
                .await
                .expect("c writes the partition");
        }
        let heads = [
            location.partition_log(EAST).await.join("head"),
            location.partition_log(WEST).await.join("head"),
        ];
        let mut replay = Self {
            location,
            heads,
            c: Some(c),
            c_write: None,
            c_crashed: false,
            c_restarted: false,
            holder: [0, 0],
            holders: [x, y],
            takeovers: [None, None],
            used: BTreeMap::new(),
            collapsed: BTreeMap::new(),
        };
        replay.start_write().await;
        replay
    }

    /// Start `c`'s write across both partitions with every request of its
    /// transaction held.
    async fn start_write(&mut self) {
        let c = Arc::clone(self.c.as_ref().expect("c"));
        let ids = [c.child(EAST).await, c.child(WEST).await];
        let mut rows = Vec::new();
        for p in [P, Q] {
            let sequence = c
                .catalog
                .reserve_sequence_numbers(&ids[p], 1)
                .await
                .expect("reserve");
            rows.push(data(&ids[p], NEW[p], sequence));
        }
        arm(&c, Op::Create, |path| path.as_ref().ends_with("/intent"));
        for head in &self.heads {
            for _ in 0..2 {
                let head = head.clone();
                arm(&c, Op::Cas, move |path| path == &head);
            }
        }
        arm(&c, Op::Create, |path| path.as_ref().ends_with("/decision"));
        arm(&c, Op::Delete, |path| path.as_ref().ends_with("/intent"));
        arm(&c, Op::Delete, |path| path.as_ref().ends_with("/decision"));
        self.c_write = Some(tokio::spawn(async move {
            let snapshots = [
                uuid::Uuid::now_v7().to_string(),
                uuid::Uuid::now_v7().to_string(),
            ];
            c.catalog
                .commit_overwrites(&[
                    OverwriteCommit {
                        table_id: &ids[P],
                        new_snapshot_id: &snapshots[P],
                        inlined: Some(&rows[P]),
                        delete_files: &[],
                        files: None,
                    },
                    OverwriteCommit {
                        table_id: &ids[Q],
                        new_snapshot_id: &snapshots[Q],
                        inlined: Some(&rows[Q]),
                        delete_files: &[],
                        files: None,
                    },
                ])
                .await
        }));
    }

    fn collapse(&mut self, what: &'static str) {
        *self.collapsed.entry(what).or_default() += 1;
    }

    /// Wait for `instance`'s next held request matching `wanted`, not yet
    /// handled, while `task` runs: `None` once `task` finished without one.
    async fn next_held<T>(
        &mut self,
        identity: &'static str,
        instance: &Instance,
        task: Option<&JoinHandle<T>>,
        wanted: impl Fn(&Path) -> bool,
    ) -> Option<u64> {
        let deadline = std::time::Instant::now() + WAIT;
        loop {
            let used = self.used.entry(identity).or_default();
            if let Some((id, _)) = instance
                .requests
                .held_paths()
                .into_iter()
                .find(|(id, path)| !used.contains(id) && wanted(path))
            {
                used.insert(id);
                return Some(id);
            }
            if task.is_none_or(JoinHandle::is_finished) {
                return None;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a request of {identity} is held within {WAIT:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    /// Deliver and answer `c`'s next held request matching `wanted`: whether it
    /// landed, or `None` when `c` sent none.
    async fn send_c(&mut self, wanted: impl Fn(&Path) -> bool) -> Result<Option<bool>, String> {
        let c = Arc::clone(self.c.as_ref().ok_or("c is down")?);
        let write = self.c_write.take();
        let id = self.next_held("c", &c, write.as_ref(), wanted).await;
        self.c_write = write;
        let Some(id) = id else {
            return Ok(None);
        };
        let landed = c.requests.deliver(id).await.is_ok();
        c.requests
            .respond_as_stored(id)
            .map_err(|e| e.to_string())?;
        Ok(Some(landed))
    }

    async fn act(&mut self, action: &str) -> Result<(), String> {
        let (name, argument) = match action.split_once('(') {
            Some((name, rest)) => (name, rest.trim_end_matches(')')),
            None => (action, ""),
        };
        let p: usize = argument.parse().unwrap_or(0);
        match name {
            "Intent" => {
                self.send_c(|path| path.as_ref().ends_with("/intent"))
                    .await?
                    .ok_or("c sent no intent")?;
            }
            "Prepare" | "CoordinatorResolve" => {
                let head = self.heads[p].clone();
                self.send_c(move |path| path == &head)
                    .await?
                    .ok_or_else(|| format!("c sent no head write to partition {p}"))?;
            }
            "Decide" => {
                self.send_c(|path| path.as_ref().ends_with("/decision"))
                    .await?
                    .ok_or("c sent no decision")?;
            }
            "RemoveIntent" | "RemoveDecision" => {
                let name = if name == "RemoveIntent" {
                    "/intent"
                } else {
                    "/decision"
                };
                self.send_c(move |path| path.as_ref().ends_with(name))
                    .await?
                    .ok_or("c removed nothing")?;
                if name == "/decision" {
                    self.finish_c_write().await;
                }
            }
            "CoordinatorCrash" => {
                if let Some(c) = self.c.take() {
                    // Held requests stay held: clearing the rules first
                    // would let a request sent meanwhile land.
                    for op in [Op::Create, Op::Cas, Op::Put, Op::Delete] {
                        c.requests.fail_while(op, |_| true);
                    }
                    if let Some(write) = self.c_write.take() {
                        write.abort();
                        let _ = write.await;
                    }
                }
                self.c_crashed = true;
            }
            "CoordinatorRestart" => self.restart_c().await?,
            "RecoverAtOpen" => self.collapse("recovery at open, run by the restart"),
            "Takeover" => {
                let who = Arc::clone(&self.holders[p]);
                arm(&who, Op::Create, |path| {
                    path.as_ref().ends_with("/decision")
                });
                let task = {
                    let who = Arc::clone(&who);
                    tokio::spawn(async move {
                        who.catalog
                            .hold_partitions(DATASET, &[values(VALUES[p])])
                            .await
                    })
                };
                let identity = if p == P { "x" } else { "y" };
                let held = self
                    .next_held(identity, &who, Some(&task), |path| {
                        path.as_ref().ends_with("/decision")
                    })
                    .await;
                self.holder[p] = p + 1;
                self.takeovers[p] = Some((task, held));
            }
            "ResolveAtTakeover" => self.finish_takeover(p).await?,
            "Serve" => self.all_or_none().await?,
            "ReadHead" | "ReadDecision" | "ReadIntent" | "Close" => {
                self.collapse("reader step, done by the replica's follow");
            }
            other => return Err(format!("unmapped action {other}")),
        }
        Ok(())
    }

    async fn finish_c_write(&mut self) {
        if let Some(write) = self.c_write.take() {
            let _ = tokio::time::timeout(WAIT, write)
                .await
                .expect("c's write finishes");
        }
    }

    async fn finish_takeover(&mut self, p: usize) -> Result<(), String> {
        let Some((task, held)) = self.takeovers[p].take() else {
            return Ok(());
        };
        let who = Arc::clone(&self.holders[p]);
        if let Some(id) = held {
            let _ = who.requests.deliver(id).await;
            who.requests
                .respond_as_stored(id)
                .map_err(|e| e.to_string())?;
        } else {
            self.collapse("takeover resolved within the takeover");
        }
        who.requests.clear_rules();
        tokio::time::timeout(WAIT, task)
            .await
            .map_err(|_| format!("partition {p}'s takeover finishes"))?
            .map_err(|e| e.to_string())?
            .map_err(|e| format!("partition {p}'s takeover: {e}"))
    }

    async fn restart_c(&mut self) -> Result<(), String> {
        let c = Arc::new(start(&self.location, "c", config()).await);
        let held: Vec<Vec<String>> = [P, Q]
            .into_iter()
            .filter(|p| self.holder[*p] == 0)
            .map(|p| values(VALUES[p]))
            .collect();
        c.catalog
            .hold_partitions(DATASET, &held)
            .await
            .map_err(|e| format!("the restarted coordinator holds its partitions: {e}"))?;
        self.c = Some(c);
        self.c_restarted = true;
        Ok(())
    }

    /// A fresh replica serves all of the write or none of it, and the write
    /// only when it committed.
    async fn all_or_none(&self) -> Result<(), String> {
        let replica = self.location.committed().await;
        let mut shown = [false; 2];
        for p in [P, Q] {
            let rows = served(&replica, VALUES[p]).await.0;
            shown[p] = rows == NEW[p];
            if !shown[p] && rows != OLD[p] {
                return Err(format!("partition {p} serves {rows:?}"));
            }
        }
        if shown[P] != shown[Q] {
            return Err(format!(
                "readers see a cross-partition transaction in every partition or none: a replica serves {shown:?}"
            ));
        }
        if shown[P]
            && self.decision().await != Some(true)
            && self.resolutions().await != [Some(true); 2]
        {
            return Err("readers never see an aborted or undecided transaction".into());
        }
        Ok(())
    }

    /// The decision object, if any.
    async fn decision(&self) -> Option<bool> {
        let objects = &self.location.objects;
        let listed: Vec<_> = objects.list(None).try_collect().await.ok()?;
        let path = listed
            .into_iter()
            .find(|meta| meta.location.as_ref().ends_with("/decision"))?
            .location;
        let bytes = objects.get(&path).await.ok()?.bytes().await.ok()?;
        let decision = cayenne_metastore_actions::proto::Decision::decode(bytes).ok()?;
        Some(decision.outcome == cayenne_metastore_actions::proto::Outcome::Commit as i32)
    }

    async fn intent(&self) -> bool {
        let listed: Vec<_> = self
            .location
            .objects
            .list(None)
            .try_collect()
            .await
            .unwrap_or_default();
        listed
            .iter()
            .any(|meta| meta.location.as_ref().ends_with("/intent"))
    }

    /// Each partition log's `Prepare` and `Resolve` of the transaction.
    async fn logs(&self) -> [LogView; 2] {
        let mut out = [LogView {
            prepared: false,
            resolved: None,
        }; 2];
        for p in [P, Q] {
            let log = Path::from(
                self.heads[p]
                    .as_ref()
                    .strip_suffix("/head")
                    .expect("a head path"),
            );
            let (_, opened) =
                object_store_occ::headlog::Reader::open(Arc::clone(&self.location.objects), log)
                    .await
                    .expect("read the partition log");
            for record in opened.records {
                for payload in object_store_occ::headlog::Group::decode(record.record.payload)
                    .expect("group")
                    .payloads
                {
                    for action in Record::decode(payload).expect("record").actions {
                        match action.kind {
                            Some(Kind::Prepare(_)) => out[p].prepared = true,
                            Some(Kind::Resolve(resolve)) => {
                                out[p].resolved.get_or_insert(resolve.commit);
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        out
    }

    async fn resolutions(&self) -> [Option<bool>; 2] {
        let logs = self.logs().await;
        [logs[P].resolved, logs[Q].resolved]
    }

    /// One outcome: every `Resolve` agrees with the decision, and with each
    /// other.
    async fn one_outcome(&self) -> Result<(), String> {
        let decision = self.decision().await;
        let resolved = self.resolutions().await;
        let outcomes: BTreeSet<bool> = resolved.iter().flatten().copied().collect();
        if outcomes.len() > 1 || decision.is_some_and(|d| outcomes.iter().any(|o| *o != d)) {
            return Err(format!(
                "one outcome per cross-partition transaction: decision {decision:?}, resolutions {resolved:?}"
            ));
        }
        Ok(())
    }

    async fn compare(&self, step: &Step) -> Result<(), String> {
        let logs = self.logs().await;
        for p in [P, Q] {
            let model = LogView {
                prepared: step.logs[p].prepared,
                resolved: step.logs[p].resolved,
            };
            if logs[p] != model {
                return Err(format!(
                    "partition {p}'s log holds {:?}, the model's {model:?}",
                    logs[p]
                ));
            }
        }
        let decision = self.decision().await;
        if decision != step.decision {
            return Err(format!(
                "the decision is {decision:?}, the model's {:?}",
                step.decision
            ));
        }
        let intent = self.intent().await;
        if intent != step.intent {
            return Err(format!(
                "the intent exists: {intent}, in the model: {}",
                step.intent
            ));
        }
        Ok(())
    }

    /// Run the trace to its end and require progress.
    async fn progress(&mut self) -> Result<(), String> {
        // Send everything `c` still holds, in order, until its write returns.
        if let Some(c) = self.c.clone() {
            c.requests.clear_rules();
            while self.c_write.as_ref().is_some_and(|w| !w.is_finished()) {
                let write = self.c_write.take();
                let id = self.next_held("c", &c, write.as_ref(), |_| true).await;
                self.c_write = write;
                let Some(id) = id else { break };
                let _ = c.requests.deliver(id).await;
                let _ = c.requests.respond_as_stored(id);
                self.collapse("request sent at the end");
            }
            self.finish_c_write().await;
        }
        for p in [P, Q] {
            self.finish_takeover(p).await?;
        }
        if self.c_crashed && !self.c_restarted && self.holder.contains(&0) {
            self.restart_c().await?;
            self.collapse("coordinator restarted at the end");
        }
        for p in [P, Q] {
            let log = self.logs().await[p];
            let prepared =
                crate::object_native_partition_writers_test::prepared(&self.location, VALUES[p])
                    .await;
            if prepared != 0 {
                return Err(format!(
                    "every partition eventually accepts writes again: partition {p} still holds the transaction prepared ({log:?})"
                ));
            }
            let writer = if self.holder[p] == 0 {
                Arc::clone(self.c.as_ref().ok_or("c is down")?)
            } else {
                Arc::clone(&self.holders[p])
            };
            writer
                .commit(VALUES[p], &[100 + i64::try_from(p).unwrap_or(0)], None)
                .await
                .map_err(|e| {
                    format!("every partition eventually accepts writes again: partition {p}: {e}")
                })?;
        }
        let replica = self.location.committed().await;
        let committed =
            self.decision().await == Some(true) || self.resolutions().await == [Some(true); 2];
        for p in [P, Q] {
            let mut expected: Vec<i64> = if committed { NEW[p] } else { OLD[p] }.to_vec();
            expected.push(100 + i64::try_from(p).unwrap_or(0));
            expected.sort_unstable();
            let rows = served(&replica, VALUES[p]).await.0;
            if rows != expected {
                return Err(format!(
                    "partition {p} serves {rows:?} after the write's outcome (committed: {committed}), expected {expected:?}"
                ));
            }
        }
        Ok(())
    }
}

/// The schedule of `trace` without the actions the code does not have.
fn code_schedule(trace: &Trace) -> Vec<String> {
    trace
        .actions
        .iter()
        .filter(|action| {
            ![
                "HolderResolve",
                "HolderAbort",
                "ReadLease",
                "Deadline",
                "HolderScan",
            ]
            .iter()
            .any(|skip| action.starts_with(skip))
        })
        .cloned()
        .collect()
}

/// The schedule of a `partition-logs` (or `-exhaust`) trace as this replay's
/// actions: its cross-partition transaction, the takeover of P and its
/// readers. In that model the coordinator is a process of its own beside each
/// partition's writer; in the code the instance that writes both partitions
/// coordinates a write across them, so `c` plays the coordinator and both
/// partitions' writers, and the instance that takes P over is `x`.
///
/// - `Intent`, `Prepare(p)`, `Decide`, `RemoveIntent`, `RemoveDecision`,
///   `CoordinatorCrash` and the reader's actions map as in this module's
///   table; `Takeover` is `Takeover(0)`.
/// - `ResolveTxn(p)` is `c`'s `Resolve` of p while `c` runs; on P once `x`
///   took it over, it is `x`'s takeover resolving it (`ResolveAtTakeover(0)`);
///   once `c` crashed, it is `c`'s restart, whose takeover resolves the
///   partitions it still holds (collapsed).
/// - `AbortAfterDeadline` once `c` crashed is that restart too: the code
///   aborts an undecided transaction when a log holding it prepared is taken
///   over, at once rather than after a deadline. While `c` runs it is not
///   replayed: no other process aborts a live coordinator's transaction.
/// - Not replayed: the ingest writers' actions (`Buffer`, `Publish`,
///   `UnknownNotApplied`, `Resolve`, `Retry`, `Position`, `Crash`,
///   `Restart`), whose protocol on each log the `commits` and
///   `source-positions` replays in `object_store_occ` and
///   `object_native_source_replay_test` cover; `Deadline`, a clock; and
///   `Direct`, a write across partitions without an intent, which the code
///   never makes (the `txn-without-intent` control).
fn partition_logs_schedule(actions: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let (mut crashed, mut restarted, mut taken) = (false, false, false);
    for action in actions {
        let (name, argument) = match action.split_once('(') {
            Some((name, rest)) => (name, rest.trim_end_matches(')')),
            None => (action.as_str(), ""),
        };
        match name {
            "Intent" | "Prepare" | "Decide" | "RemoveIntent" | "RemoveDecision" | "ReadHead"
            | "Close" | "ReadDecision" | "ReadIntent" | "Serve" => out.push(action.clone()),
            "CoordinatorCrash" => {
                crashed = true;
                out.push(action.clone());
            }
            "Takeover" => {
                taken = true;
                out.push("Takeover(0)".into());
            }
            "ResolveTxn" if argument == "0" && taken => out.push("ResolveAtTakeover(0)".into()),
            "ResolveTxn" if !crashed => out.push(format!("CoordinatorResolve({argument})")),
            "ResolveTxn" | "AbortAfterDeadline" if crashed && !restarted => {
                restarted = true;
                out.push("CoordinatorRestart".into());
            }
            _ => {}
        }
    }
    out
}

/// What the replay reports for a trace (read through `Debug`).
#[derive(Debug, Default)]
#[expect(dead_code, reason = "the fields are reported through `Debug`")]
struct Ended {
    collapsed: BTreeMap<&'static str, usize>,
    /// Whether the shipped fix's model enables the schedule, so the code was
    /// compared with it after every action.
    compared: bool,
    /// The restart's step, up to which the code was compared.
    compared_until_restart: Option<usize>,
}

async fn replay(trace: &Trace, local: bool, late: bool) -> Result<Ended, String> {
    let (schedule, steps) = if trace.run.contains("-takeover-txn") {
        let schedule = code_schedule(trace);
        let fix = if trace.run.contains("coordinator-crash") {
            "partition-logs-takeover-txn-holder-aborts-at-takeover-coordinator-crash"
        } else {
            "partition-logs-takeover-txn-holder-aborts-at-takeover"
        };
        let steps = cayenne_metastore_model::partition_takeover_txn_steps(fix, &schedule);
        (schedule, steps)
    } else {
        (partition_logs_schedule(&trace.actions), None)
    };
    let mut replay = Replay::new(local, late).await;
    let mut restart_at = None;
    for (index, action) in schedule.iter().enumerate() {
        let at = |e: String| format!("{} local={local} step {index} {action}: {e}", trace.label());
        if std::env::var_os("REPLAY_STEPS").is_some() {
            eprintln!("step {index} {action}");
        }
        replay.act(action).await.map_err(at)?;
        replay.one_outcome().await.map_err(at)?;
        // The restart's recovery takes another path in the code than in the
        // model (see the module doc), so the code is compared with the model
        // only up to the restart.
        if action == "CoordinatorRestart" && steps.is_some() {
            restart_at = Some(index);
        }
        if let (Some(steps), None) = (&steps, restart_at) {
            replay.compare(&steps[index]).await.map_err(at)?;
        }
    }
    replay
        .progress()
        .await
        .map_err(|e| format!("{} local={local} at the end: {e}", trace.label()))?;
    replay
        .one_outcome()
        .await
        .map_err(|e| format!("{}: {e}", trace.label()))?;
    Ok(Ended {
        collapsed: std::mem::take(&mut replay.collapsed),
        compared: steps.is_some(),
        compared_until_restart: restart_at,
    })
}

async fn replay_file(text: &str) {
    replay_file_with(text, false).await;
}

async fn replay_file_with(text: &str, late: bool) {
    let mut failures = Vec::new();
    let mut replayed = 0;
    for trace in traces(text) {
        if std::env::var("REPLAY_ONLY").is_ok_and(|only| !trace.label().contains(&only)) {
            continue;
        }
        for local in [false, true] {
            let replayed_trace = tokio::time::timeout(
                std::time::Duration::from_secs(120),
                replay(&trace, local, late),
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

/// regression test for F1 (fixed in d91652224b): the traces in which the code
/// before the fix left a partition prepared that nobody resolves. Replayed on
/// the code, every partition accepts a write again and readers see all of the
/// write or none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takeover_txn_current_defect_traces_make_progress() {
    replay_file(include_str!(
        "../traces/partition-logs-takeover-txn-current.jsonl"
    ))
    .await;
    replay_file(include_str!(
        "../traces/partition-logs-takeover-txn-current-coordinator-crash.jsonl"
    ))
    .await;
}

/// The shipped fix's witnesses, and design (i)'s, whose schedules run without
/// the holder actions the code does not have.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn takeover_txn_fix_and_holder_resolves_witnesses() {
    for text in [
        include_str!("../traces/partition-logs-takeover-txn-holder-aborts-at-takeover.jsonl"),
        include_str!(
            "../traces/partition-logs-takeover-txn-holder-aborts-at-takeover-coordinator-crash.jsonl"
        ),
        include_str!("../traces/partition-logs-takeover-txn-holder-resolves.jsonl"),
        include_str!(
            "../traces/partition-logs-takeover-txn-holder-resolves-coordinator-crash.jsonl"
        ),
    ] {
        replay_file(text).await;
    }
}

/// The current-defect traces with the new holders opening their catalogs
/// before the partitions are registered: each takeover is then the first open
/// of the partition's log (`hold_partitions` opens it as its writer through
/// `open_with_unit`), which does not run the takeover resolution
/// `take_over_at` runs, so a partition taken over this way mid-transaction
/// stays prepared. Fails on the code at 012821a427 (F1 by a first open).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "reproduces F1 by a first open of a taken-over partition log; fails until a takeover through open settles undecided transactions"]
async fn takeover_txn_current_defect_traces_take_over_by_opening() {
    replay_file_with(
        include_str!("../traces/partition-logs-takeover-txn-current.jsonl"),
        true,
    )
    .await;
}

/// The `partition-logs` witnesses' cross-partition transactions, takeovers
/// and readers (see [`partition_logs_schedule`]): every one keeps one outcome
/// and all-or-none reads, and finishes with every partition writable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_logs_transaction_witnesses() {
    replay_file(include_str!("../traces/partition-logs.jsonl")).await;
}

/// The reader controls of `partition-logs`: a replica of the code, which
/// resolves `Prepare`s from the decision and closes over the transaction,
/// serves all of the write or none of it where the controls' readers do not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_logs_reader_controls() {
    for text in [
        include_str!("../traces/partition-logs-reader-ignores-intents.jsonl"),
        include_str!("../traces/partition-logs-reader-without-closure.jsonl"),
    ] {
        replay_file(text).await;
    }
}

/// Seeded random walks over `partition-logs` (seed 42, 20 walks of up to 40
/// steps), for breadth beyond the witnesses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_logs_walks() {
    replay_file(include_str!("../traces/partition-logs-walk.jsonl")).await;
}
