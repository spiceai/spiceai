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

//! `partition-logs-creation*`: a partition's registration and the creation of
//! its log.
//!
//! Instances: `a` writes the dataset log and is assigned P (`east`), the
//! model's writer 0 at generation 1; `b` (writer 1) is assigned P at the
//! model's `Takeover`, and `a` no longer is.
//!
//! | Model action | Real operation |
//! |---|---|
//! | `Step(0)` registering | `a.register(P)`, its create of P's log head held: the registration commits on the dataset log first |
//! | `Step(0)` creating the head | deliver and answer the held head create; `register` returns |
//! | `Step(i)` writing | the writer commits a row to P and is told saved, or is refused |
//! | `Step(1)` registering | `b.register(P)` whole: it creates the head too, so `b`'s create-head step is none (collapsed) |
//! | `Crash(i)` | abort the writer's call, fail everything it sends, drop it |
//! | `Restart(i)` | open the instance again (same identity) and, while it is still assigned P, hold P: an open completes a registered partition with no head |
//! | `Takeover` | assign P to `b` and no longer to `a`; `b` takes P over at once when P is registered, completing its head if it has none |
//!
//! The model's controls change the order of the steps (`head-before-registration`
//! creates the head and commits data before registering) or drop the open's
//! completion (`no-headless-completion`); the code does neither, so a
//! control's schedule runs as the code's own order of steps and the replay
//! checks the guarantees the control breaks: no data is acknowledged on a log
//! the dataset log does not register, and at the end the instance P is
//! assigned to commits to it.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Trace, parent, start, traces};
use crate::object_native_partition_writers_test::{
    DATASET, EAST, Instance, Location, WAIT, served, values,
};
use cayenne::MetadataCatalog;
use cayenne::metastore::object_native::NativeCatalogConfig;
use cayenne_metastore_model::PartitionCreationStep as Step;
use object_store::{ObjectStoreExt, path::Path};
use object_store_sim::{Op, fault::Fault};
use tokio::task::JoinHandle;

/// The code's own next step for a writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Register,
    CreateHead,
    Write,
    Stopped,
}

struct Writer {
    identity: &'static str,
    instance: Option<Arc<Instance>>,
    phase: Option<Phase>,
    register: Option<(JoinHandle<cayenne::CatalogResult<String>>, Option<u64>)>,
    assigned: bool,
}

struct Replay {
    location: Location,
    writers: [Writer; 2],
    /// Rows each writer was told were saved.
    saved: Vec<i64>,
    next_row: i64,
    collapsed: BTreeMap<&'static str, usize>,
}

fn is_partition_head(path: &Path) -> bool {
    path.as_ref().contains("/partitions/") && path.as_ref().ends_with("/head")
}

impl Replay {
    async fn new(local: bool) -> Self {
        let location = Location::new(local);
        let a = Arc::new(start(&location, "a", NativeCatalogConfig::default()).await);
        a.create_empty().await;
        a.hold(&[EAST]).await.expect("a is assigned P");
        let b = Arc::new(start(&location, "b", NativeCatalogConfig::default()).await);
        Self {
            location,
            writers: [
                Writer {
                    identity: "a",
                    instance: Some(a),
                    phase: Some(Phase::Register),
                    register: None,
                    assigned: true,
                },
                Writer {
                    identity: "b",
                    instance: Some(b),
                    phase: None,
                    register: None,
                    assigned: false,
                },
            ],
            saved: Vec::new(),
            next_row: 1,
            collapsed: BTreeMap::new(),
        }
    }

    async fn registered(&self) -> bool {
        let committed = self.location.committed().await;
        let parent = parent(&self.location).await;
        committed
            .get_partitions(&parent)
            .await
            .is_ok_and(|partitions| !partitions.is_empty())
    }

    async fn head_exists(&self) -> bool {
        let Some(log) = self
            .location
            .committed()
            .await
            .partition_log(DATASET, &values(EAST))
        else {
            return false;
        };
        self.location.objects.head(&log.join("head")).await.is_ok()
    }

    /// The code's phase after an open or takeover, from storage.
    async fn opened_phase(&self) -> Phase {
        if self.registered().await {
            Phase::Write
        } else {
            Phase::Register
        }
    }

    async fn step(&mut self, i: usize) -> Result<(), String> {
        let instance = Arc::clone(self.writers[i].instance.as_ref().ok_or("writer is down")?);
        match self.writers[i].phase {
            Some(Phase::Register) if i == 0 => {
                instance
                    .requests
                    .arm(Op::Create, is_partition_head, Fault::Hold);
                let task = {
                    let instance = Arc::clone(&instance);
                    tokio::spawn(async move { instance.register(EAST).await })
                };
                let held = super::held_or_done(&instance, None, &task).await;
                if held.is_none() {
                    instance.requests.clear_rules();
                    let outcome = task.await.map_err(|e| e.to_string())?;
                    self.writers[i].phase = Some(if outcome.is_ok() {
                        self.collapse("head created within the registration");
                        Phase::Write
                    } else {
                        Phase::Stopped
                    });
                    return Ok(());
                }
                self.writers[i].register = Some((task, held));
                self.writers[i].phase = Some(Phase::CreateHead);
            }
            Some(Phase::Register) => {
                let outcome = instance.register(EAST).await;
                self.writers[i].phase = Some(if outcome.is_ok() {
                    Phase::CreateHead
                } else {
                    Phase::Stopped
                });
            }
            Some(Phase::CreateHead) => {
                if let Some((task, held)) = self.writers[i].register.take() {
                    if let Some(id) = held {
                        let _ = instance.requests.deliver(id).await;
                        instance
                            .requests
                            .respond_as_stored(id)
                            .map_err(|e| e.to_string())?;
                    }
                    instance.requests.clear_rules();
                    let outcome = tokio::time::timeout(WAIT, task)
                        .await
                        .map_err(|_| "the registration finishes")?
                        .map_err(|e| e.to_string())?;
                    self.writers[i].phase = Some(if outcome.is_ok() {
                        Phase::Write
                    } else {
                        Phase::Stopped
                    });
                } else {
                    self.collapse("head created by the registration");
                    self.writers[i].phase = Some(Phase::Write);
                }
            }
            Some(Phase::Write) => {
                let row = self.next_row;
                self.next_row += 1;
                match instance.commit(EAST, &[row], None).await {
                    Ok(()) => {
                        self.saved.push(row);
                        self.writers[i].phase = None;
                    }
                    Err(_) => self.writers[i].phase = Some(Phase::Stopped),
                }
            }
            Some(Phase::Stopped) | None => {}
        }
        Ok(())
    }

    fn collapse(&mut self, what: &'static str) {
        *self.collapsed.entry(what).or_default() += 1;
    }

    async fn act(&mut self, action: &str) -> Result<(), String> {
        let (name, argument) = match action.split_once('(') {
            Some((name, rest)) => (name, rest.trim_end_matches(')')),
            None => (action, ""),
        };
        let i: usize = argument.parse().unwrap_or(0);
        match name {
            "Step" => self.step(i).await?,
            "Crash" => {
                if let Some(instance) = self.writers[i].instance.take() {
                    instance.requests.clear_rules();
                    for op in [Op::Create, Op::Cas, Op::Put, Op::Delete] {
                        instance.requests.fail_while(op, |_| true);
                    }
                    if let Some((task, _)) = self.writers[i].register.take() {
                        task.abort();
                        let _ = task.await;
                    }
                }
            }
            "Restart" => {
                let identity = self.writers[i].identity;
                let instance =
                    Arc::new(start(&self.location, identity, NativeCatalogConfig::default()).await);
                if self.writers[i].assigned {
                    instance
                        .hold(&[EAST])
                        .await
                        .map_err(|e| format!("{identity} holds P again: {e}"))?;
                    self.writers[i].phase = Some(self.opened_phase().await);
                } else {
                    self.writers[i].phase = Some(Phase::Stopped);
                }
                self.writers[i].instance = Some(instance);
            }
            "Takeover" => {
                self.writers[0].assigned = false;
                if let Some(a) = self.writers[0].instance.clone() {
                    let unassign =
                        tokio::spawn(async move { a.catalog.hold_partitions(DATASET, &[]).await });
                    if self.writers[0].register.is_none() {
                        unassign
                            .await
                            .map_err(|e| e.to_string())?
                            .map_err(|e| e.to_string())?;
                    }
                }
                let b = Arc::clone(self.writers[1].instance.as_ref().ok_or("b is down")?);
                b.hold(&[EAST]).await.map_err(|e| e.to_string())?;
                self.writers[1].assigned = true;
                self.writers[1].phase = Some(self.opened_phase().await);
            }
            other => return Err(format!("unmapped action {other}")),
        }
        Ok(())
    }

    /// No data is acknowledged on a partition log the dataset log does not
    /// register.
    async fn guarantees(&self) -> Result<(), String> {
        if !self.saved.is_empty() && !self.registered().await {
            return Err(format!(
                "no unregistered partition log with acknowledged data: rows {:?} saved",
                self.saved
            ));
        }
        Ok(())
    }

    async fn compare(&self, step: &Step) -> Result<(), String> {
        let registered = self.registered().await;
        if registered != step.registered {
            return Err(format!(
                "registered: {registered}, the model's {}",
                step.registered
            ));
        }
        let head = self.head_exists().await;
        if head != step.head.is_some() {
            return Err(format!(
                "P's head exists: {head}, the model's {:?}",
                step.head
            ));
        }
        if self.saved.len() != step.data.len() {
            return Err(format!(
                "acknowledged rows {:?}, the model's {:?}",
                self.saved, step.data
            ));
        }
        for i in 0..2 {
            // The model stops a writer at its first step after it lost P's
            // lease; the code's writer finds out at its next write, and
            // meanwhile does not write P.
            let stopped = self.writers[i].phase == Some(Phase::Stopped)
                || step.phases[i] == Some("stopped")
                    && self.writers[i]
                        .instance
                        .as_ref()
                        .is_some_and(|instance| !instance.writes(EAST));
            if stopped != (step.phases[i] == Some("stopped")) {
                return Err(format!(
                    "writer {i} is {:?}, the model's {:?}",
                    self.writers[i].phase, step.phases[i]
                ));
            }
        }
        Ok(())
    }

    /// Run the trace to its end: restart a crashed writer still assigned P,
    /// finish a registration in flight, and require the assigned writer to
    /// commit to P and every saved row to be served.
    async fn progress(&mut self) -> Result<(), String> {
        let i = usize::from(self.writers[1].assigned);
        if self.writers[i].instance.is_none() {
            self.act(&format!("Restart({i})")).await?;
            self.collapse("restart at the end");
        }
        if self.writers[i].register.is_some() {
            self.step(i).await?;
        }
        let instance = Arc::clone(self.writers[i].instance.as_ref().ok_or("down")?);
        if !self.registered().await {
            instance
                .register(EAST)
                .await
                .map_err(|e| format!("the assigned writer registers P: {e}"))?;
        }
        let row = self.next_row;
        instance
            .commit(EAST, &[row], None)
            .await
            .map_err(|e| format!("every registered partition eventually accepts writes: {e}"))?;
        self.saved.push(row);
        let mut expected = self.saved.clone();
        expected.sort_unstable();
        let rows = served(&self.location.committed().await, EAST).await.0;
        if rows != expected {
            return Err(format!("P serves {rows:?}, saved {expected:?}"));
        }
        Ok(())
    }
}

async fn replay(
    trace: &Trace,
    local: bool,
    control: bool,
) -> Result<BTreeMap<&'static str, usize>, String> {
    let steps = cayenne_metastore_model::partition_creation_steps(&trace.run, &trace.actions)
        .ok_or_else(|| format!("{}: the model does not enable the trace", trace.label()))?;
    let mut replay = Replay::new(local).await;
    for (index, (action, step)) in trace.actions.iter().zip(&steps).enumerate() {
        let at = |e: String| format!("{} local={local} step {index} {action}: {e}", trace.label());
        replay.act(action).await.map_err(at)?;
        replay.guarantees().await.map_err(at)?;
        if !control {
            replay.compare(step).await.map_err(at)?;
        }
    }
    replay
        .progress()
        .await
        .map_err(|e| format!("{} local={local} at the end: {e}", trace.label()))?;
    Ok(std::mem::take(&mut replay.collapsed))
}

async fn replay_file(text: &str, control: bool) {
    let mut failures = Vec::new();
    let mut replayed = 0;
    for trace in traces(text) {
        for local in [false, true] {
            let outcome = tokio::time::timeout(
                std::time::Duration::from_secs(120),
                replay(&trace, local, control),
            )
            .await
            .unwrap_or_else(|_| Err(format!("{} local={local}: timed out", trace.label())));
            match outcome {
                Ok(collapsed) => {
                    replayed += 1;
                    eprintln!(
                        "replayed {} local={local}: collapsed {collapsed:?}",
                        trace.label()
                    );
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
    assert!(replayed > 0, "no trace replayed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creation() {
    replay_file(
        include_str!("../traces/partition-logs-creation.jsonl"),
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creation_controls() {
    for text in [
        include_str!("../traces/partition-logs-creation-head-before-registration.jsonl"),
        include_str!("../traces/partition-logs-creation-no-headless-completion.jsonl"),
    ] {
        replay_file(text, true).await;
    }
}
