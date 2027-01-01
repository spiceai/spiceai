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

//! The scheduler places the app's local GGUF models on the executors' GPUs, and tells each
//! executor its rank of each model it holds. In a cluster whose executors have no GPU, it runs
//! each model on one executor's CPU. One scheduler places: the one with the lowest advertise
//! address, so two schedulers never send competing placements. A scheduler that starts, or
//! starts to place, first adopts the placements the executors report holding.
//!
//! Every scheduler keeps the status of each model it forwards to the executors in step with the
//! state its rank 0 reports.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use runtime_cluster::placement::{
    ExecutorHost, Instruction, NoFit, Placed, adopt, loaded_unlisted, replan,
};
use runtime_cluster::{ExecutorRegistry, ModelGroup, RankState, metrics};
use runtime_proto::scheduler_control_message::Message;
use runtime_proto::{GpuInventory, ListGpus, PlaceModel, SchedulerControlMessage};
use spicepod::component::model::{Model, ModelSource};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use super::SchedulerPeers;
use super::model_placement::forwarded_status;
use crate::Runtime;
use crate::model::GgufFootprint;

/// How long the placer waits after a change for the changes that come with it, such as the
/// other executors of a cluster that starts.
const DEBOUNCE: Duration = Duration::from_secs(1);

pub(crate) struct ModelPlacer {
    rt: Arc<Runtime>,
    registry: Arc<ExecutorRegistry>,
    peers: Arc<RwLock<SchedulerPeers>>,
    /// This scheduler's advertise address, as its peers list it.
    local_address: String,
    placed: BTreeMap<String, Placed>,
    no_fit: BTreeMap<String, NoFit>,
    /// The footprint of each Hugging Face model read from the Hub, by its `from` and `files`, so
    /// a replan does not read the Hub again.
    hub_sizes: HashMap<(String, Vec<String>), Option<GgufFootprint>>,
    /// The footprint of each model last sized, by name, which says what a model that fits
    /// nowhere needs.
    footprints: HashMap<String, GgufFootprint>,
    /// The models whose size could not be read, warned about once.
    size_warned: HashSet<String>,
    /// The take-offs, by model and executor, that could not be sent: sent again each round
    /// until one is sent or the model is placed on the executor again.
    unsent_take_offs: BTreeSet<(String, String)>,
    last_sequence: u64,
    /// Whether this scheduler adopted the placements the executors hold since it started to
    /// place.
    adopted: bool,
}

impl ModelPlacer {
    pub(crate) fn new(
        rt: Arc<Runtime>,
        registry: Arc<ExecutorRegistry>,
        peers: Arc<RwLock<SchedulerPeers>>,
    ) -> Self {
        let cluster = &rt.df.cluster_config;
        let local_address = cluster
            .node_advertise_address()
            .map_or_else(String::new, |host| {
                format!("{host}:{}", cluster.node_bind_address().port())
            });
        Self {
            rt,
            registry,
            peers,
            local_address,
            placed: BTreeMap::new(),
            no_fit: BTreeMap::new(),
            hub_sizes: HashMap::new(),
            footprints: HashMap::new(),
            size_warned: HashSet::new(),
            unsent_take_offs: BTreeSet::new(),
            last_sequence: 0,
            adopted: false,
        }
    }

    /// Places the models again each time what they are placed by changes, until `cancel`.
    pub(crate) async fn run(mut self, cancel: CancellationToken) -> Result<(), crate::Error> {
        let wakeups = self.registry.model_placer_wakeups();
        loop {
            tokio::select! {
                () = wakeups.notified() => {}
                () = cancel.cancelled() => return Ok(()),
            }
            tokio::select! {
                () = tokio::time::sleep(DEBOUNCE) => {}
                () = cancel.cancelled() => return Ok(()),
            }
            let peers: Vec<String> = self
                .peers
                .read()
                .await
                .values()
                .map(|peer| peer.advertise_address.clone())
                .collect();
            if places(&self.local_address, &peers) {
                self.place().await;
            } else {
                self.placed.clear();
                self.no_fit.clear();
                self.unsent_take_offs.clear();
                self.adopted = false;
            }
            self.update_forwarded_statuses().await;
        }
    }

    /// Sets the status of each model this scheduler forwards from what the executors of the
    /// ranks of its placement report, or from why this placer could not place it, and counts its
    /// ranks in each state.
    async fn update_forwarded_statuses(&self) {
        let forwarded: Vec<String> = self
            .rt
            .llm_runtime_stores
            .forwarded()
            .read()
            .iter()
            .cloned()
            .collect();
        let status = self.rt.status();
        for model in forwarded {
            // Not before its handlers are registered: a request finds a ready model.
            if !self
                .rt
                .model_capabilities()
                .read()
                .await
                .contains_key(&model)
            {
                continue;
            }
            let group = self.registry.model_group(&model);
            for state in RankState::ALL {
                let ranks = group.as_ref().map_or(0, |group| {
                    group
                        .ranks
                        .iter()
                        .filter(|rank| rank.state() == state)
                        .count()
                });
                metrics::set_model_ranks(
                    &model,
                    state.as_str(),
                    u64::try_from(ranks).unwrap_or(u64::MAX),
                );
            }
            let now = forwarded_status(
                &model,
                group.as_ref(),
                self.no_fit
                    .get(&model)
                    .map(|no_fit| no_fit_message(&model, *no_fit, self.footprints.get(&model))),
            );
            if status.get_model_status(&model).as_ref() != Some(&now) {
                status.update_model(&model, now);
            }
        }
    }

    /// Adopts the placements that the executors report holding, so a scheduler that starts again
    /// keeps the models where they are loaded. Once, before its first plan.
    fn adopt_held(
        &mut self,
        needs: &[(String, u64)],
        reported: &HashMap<String, GpuInventory>,
        hosts: &HashMap<String, ExecutorHost>,
    ) {
        if std::mem::replace(&mut self.adopted, true) {
            return;
        }
        let adopted = adopt(
            &self.registry.held_models_snapshot(),
            reported,
            hosts,
            needs,
        );
        for (model, placed) in adopted {
            if self.placed.contains_key(&model) {
                continue;
            }
            self.last_sequence = self.last_sequence.max(placed.sequence);
            tracing::info!(
                "Kept the placement the executors hold. {}",
                describe_placement(&model, &placed)
            );
            self.placed.insert(model, placed);
        }
    }

    async fn place(&mut self) {
        let reported = self.registry.gpus_snapshot();
        if reported.is_empty() {
            return;
        }
        let Some(app) = self.rt.read_app().await else {
            return;
        };
        let needs = self.needs(&app.models).await;
        let hosts = self.registry.executor_hosts_snapshot();
        self.adopt_held(&needs, &reported, &hosts);
        if needs.is_empty() && self.placed.is_empty() && self.unsent_take_offs.is_empty() {
            return;
        }
        self.last_sequence = next_sequence(self.last_sequence, &reported, unix_millis());
        let lost_links = lost_links(&self.placed, |model| self.registry.model_group(model));
        let plan = replan(
            &needs,
            &self.placed,
            &reported,
            &hosts,
            &lost_links,
            llms::chat::gguf_files::weights_budget,
            self.last_sequence,
        );

        for (model, reason) in &plan.regrouped {
            tracing::warn!(
                "Placing model '{model}' again, because {}.",
                reason.because()
            );
            metrics::record_model_regroup(model, reason.as_str());
        }
        let mut placed = plan.placed;
        let instructions = with_unsent_take_offs(
            plan.instructions,
            std::mem::take(&mut self.unsent_take_offs),
            &placed,
            &reported,
        );
        for instruction in &instructions {
            let message = place_model_message(instruction, self.last_sequence);
            match self
                .registry
                .send_command(&instruction.executor, message)
                .await
            {
                Ok(()) if instruction.ranks.is_empty() => tracing::info!(
                    "Took model '{}' off executor '{}'.",
                    instruction.model,
                    instruction.executor
                ),
                Ok(()) => {}
                Err(e) => {
                    tracing::warn!(
                        "Could not send executor '{}' its placement of model '{}': {e}",
                        instruction.executor,
                        instruction.model
                    );
                    if instruction.ranks.is_empty() {
                        self.unsent_take_offs
                            .insert((instruction.model.clone(), instruction.executor.clone()));
                    } else {
                        // Placed again on the next change, so every rank hears of it.
                        placed.remove(&instruction.model);
                    }
                }
            }
        }

        for (model, now) in &placed {
            if self.placed.get(model) != Some(now) {
                tracing::info!("{}", describe_placement(model, now));
            }
        }
        for (model, no_fit) in &plan.no_fit {
            if self.no_fit.get(model) != Some(no_fit) {
                tracing::warn!(
                    "{}",
                    no_fit_message(model, *no_fit, self.footprints.get(model))
                );
            }
        }
        self.ask_loaded_to_list_gpus(&mut placed).await;
        self.placed = placed;
        self.no_fit = plan.no_fit;
    }

    /// Asks the executors of each placement in `placed` that every rank loaded to list their
    /// GPUs again, once each, and records the request: the free memory an executor reports
    /// holds its share only once it lists its GPUs after the load, as a rank other than 0 of a
    /// split gets its share from rank 0 after its own load ends. A placement with an executor
    /// that could not be asked is asked again at the next change.
    async fn ask_loaded_to_list_gpus(&self, placed: &mut BTreeMap<String, Placed>) {
        let request = self.last_sequence;
        let loaded = loaded_unlisted(placed, |model| self.registry.model_group(model));
        let executors: BTreeSet<&String> =
            loaded.iter().flat_map(|(_, executors)| executors).collect();
        let mut not_asked = BTreeSet::new();
        for executor in executors {
            if let Err(e) = self
                .registry
                .send_command(executor, list_gpus_message(request))
                .await
            {
                tracing::warn!(
                    "Could not ask executor '{executor}' to list its GPUs after a model loaded on it: {e}"
                );
                not_asked.insert(executor.clone());
            }
        }
        for (model, executors) in loaded {
            if executors
                .iter()
                .any(|executor| not_asked.contains(executor))
            {
                continue;
            }
            if let Some(placement) = placed.get_mut(&model) {
                tracing::debug!(
                    "Asked the executors of model '{model}' to list their GPUs now that it loaded (request {request})."
                );
                placement.listed_after = request;
            }
        }
    }

    /// Each of `models` that loads GGUF weights on the executors, with the bytes its weights and
    /// KV cache take. A placed model whose size cannot be read again keeps the size it was placed
    /// by.
    async fn needs(&mut self, models: &[Model]) -> Vec<(String, u64)> {
        let mut needs = Vec::new();
        for model in models {
            match self.size(model).await {
                Ok(Some(footprint)) => {
                    self.size_warned.remove(&model.name);
                    needs.push((model.name.clone(), footprint.bytes()));
                    self.footprints.insert(model.name.clone(), footprint);
                }
                Ok(None) => {
                    self.footprints.remove(&model.name);
                }
                Err(e) => {
                    if self.size_warned.insert(model.name.clone()) {
                        tracing::warn!(
                            "Could not read the size of model '{}' to place it on the executors' GPUs: {e}",
                            model.name
                        );
                    }
                    if let Some(placed) = self.placed.get(&model.name) {
                        needs.push((model.name.clone(), placed.bytes));
                    }
                }
            }
        }
        needs
    }

    async fn size(&mut self, model: &Model) -> Result<Option<GgufFootprint>, llms::chat::Error> {
        let hub_key = matches!(model.get_source(), Some(ModelSource::HuggingFace))
            .then(|| (model.from.clone(), model.hf_weight_selectors()));
        if let Some(key) = &hub_key
            && let Some(size) = self.hub_sizes.get(key)
        {
            return Ok(size.clone());
        }
        let params = self.rt.model_params(model).await;
        let size = crate::model::local_gguf_footprint(model, &params, &self.rt.secrets()).await?;
        if let Some(key) = hub_key {
            self.hub_sizes.insert(key, size.clone());
        }
        Ok(size)
    }
}

/// `instructions` and a take-off for each of `unsent` that is still owed: its executor is
/// reported, and does not hold the model in `placed` or get an instruction for it.
fn with_unsent_take_offs<S>(
    mut instructions: Vec<Instruction>,
    unsent: BTreeSet<(String, String)>,
    placed: &BTreeMap<String, Placed>,
    reported: &HashMap<String, runtime_proto::GpuInventory, S>,
) -> Vec<Instruction>
where
    S: std::hash::BuildHasher,
{
    for (model, executor) in unsent {
        let holds = placed
            .get(&model)
            .is_some_and(|placed| placed.shares.iter().any(|s| s.executor == executor));
        let instructed = instructions
            .iter()
            .any(|i| i.model == model && i.executor == executor);
        if !holds && !instructed && reported.contains_key(&executor) {
            instructions.push(Instruction {
                executor,
                model,
                rank: 0,
                ranks: Vec::new(),
            });
        }
    }
    instructions
}

/// The models of `placed` whose rank 0 reports, for the placement in force, that it lost the
/// connection to another of its ranks, by each model's `group`.
fn lost_links(
    placed: &BTreeMap<String, Placed>,
    group: impl Fn(&str) -> Option<ModelGroup>,
) -> BTreeSet<String> {
    placed
        .iter()
        .filter(|(model, placed)| {
            group(model).is_some_and(|group| {
                group
                    .ranks
                    .first()
                    .and_then(|rank| rank.held.as_ref())
                    .is_some_and(|held| held.lost_rank && held.sequence == placed.sequence)
            })
        })
        .map(|(model, _)| model.clone())
        .collect()
}

/// Whether the scheduler at `local` places models: it has the lowest advertise address of its
/// `peers`, which may list it too.
fn places(local: &str, peers: &[String]) -> bool {
    peers.iter().all(|peer| peer.as_str() >= local)
}

/// The sequence of the next placement: after the `last`, and at least the time, so a scheduler
/// that starts again sends placements newer than those it sent before.
/// The sequence of a round of placements, which is also the request of each `ListGpus` sent in
/// it: above the last one, above every request an executor listed its GPUs for, so a listing
/// for it comes after the executor got it, though another scheduler placed the models before,
/// and at least the time.
fn next_sequence(last: u64, reported: &HashMap<String, GpuInventory>, now_millis: u64) -> u64 {
    let listed_for = reported
        .values()
        .map(|inventory| inventory.listed_for)
        .max()
        .unwrap_or(0);
    last.max(listed_for).saturating_add(1).max(now_millis)
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

fn place_model_message(instruction: &Instruction, sequence: u64) -> SchedulerControlMessage {
    SchedulerControlMessage {
        message: Some(Message::PlaceModel(PlaceModel {
            model: instruction.model.clone(),
            rank: instruction.rank,
            ranks: instruction.ranks.clone(),
            sequence,
        })),
    }
}

fn list_gpus_message(request: u64) -> SchedulerControlMessage {
    SchedulerControlMessage {
        message: Some(Message::ListGpus(ListGpus { request })),
    }
}

#[expect(clippy::cast_precision_loss, reason = "a size shown to one decimal")]
fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / f64::from(1_u32 << 30))
}

/// `Placed model 'glm' on 2 executors: 'a' (rank 0, 40.0 GiB) and 'b' (rank 1, 30.0 GiB).`
fn describe_placement(model: &str, placed: &Placed) -> String {
    if let [only] = placed.shares.as_slice() {
        if placed.on_cpu {
            return format!(
                "Placed model '{model}' on executor '{}', to run on its CPU: the cluster's executors have no GPU.",
                only.executor
            );
        }
        return format!(
            "Placed model '{model}' on executor '{}' ({}).",
            only.executor,
            gib(only.bytes)
        );
    }
    let ranks: Vec<String> = placed
        .shares
        .iter()
        .enumerate()
        .map(|(rank, share)| format!("'{}' (rank {rank}, {})", share.executor, gib(share.bytes)))
        .collect();
    let listed = match ranks.split_last() {
        Some((last, [])) => last.clone(),
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
        None => String::new(),
    };
    format!(
        "Placed model '{model}' on {} executors: {listed}.",
        placed.shares.len()
    )
}

/// What a model that fits nowhere needs, what the executors offer, and what to do: with its
/// `footprint`, the share its KV cache takes and the next smaller quantization's need.
fn no_fit_message(model: &str, no_fit: NoFit, footprint: Option<&GgufFootprint>) -> String {
    let needs = match footprint {
        Some(GgufFootprint {
            weights,
            kv_cache: Some(kv_cache),
            context,
            ..
        }) => format!(
            "needs {} of GPU memory: {} for its weights and {} for the KV cache of its {context}-token context",
            gib(no_fit.need),
            gib(*weights),
            gib(*kv_cache)
        ),
        _ => format!("needs {} of GPU memory for its weights", gib(no_fit.need)),
    };
    let step_down = match footprint.and_then(|footprint| footprint.smaller.as_ref()) {
        Some((name, bytes)) => format!(
            "load the next smaller quantization of the model, {name}, which needs {}",
            gib(*bytes)
        ),
        None => "load a smaller quantization of the model".to_string(),
    };
    format!(
        "Model '{model}' {needs}, and the cluster's executors offer {}. Add executors with GPUs, or {step_down}.",
        gib(no_fit.available)
    )
}

#[cfg(test)]
mod tests {
    use runtime_cluster::placement::{Instruction, NoFit, Placed, Share};

    use crate::model::GgufFootprint;
    use runtime_proto::scheduler_control_message::Message;

    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use std::sync::Arc;

    use tokio::sync::RwLock;

    use runtime_cluster::{GroupRank, ModelGroup};
    use runtime_proto::{
        GpuInventory, HeldModel, HeldModelState, HeldModels, SchedulerControlMessage,
    };

    use super::{
        ModelPlacer, describe_placement, list_gpus_message, lost_links, next_sequence,
        no_fit_message, place_model_message, places, with_unsent_take_offs,
    };

    const GIB: u64 = 1 << 30;

    fn placed(shares: &[(&str, u64)]) -> Placed {
        Placed {
            shares: shares
                .iter()
                .map(|&(executor, gib)| Share {
                    executor: executor.to_string(),
                    bytes: gib * GIB,
                })
                .collect(),
            hosts: shares
                .iter()
                .map(|(executor, _)| (*executor).to_string())
                .collect(),
            processes: vec![String::new(); shares.len()],
            bytes: shares.iter().map(|(_, gib)| gib * GIB).sum(),
            sequence: 1,
            on_cpu: false,
            listed_after: 0,
        }
    }

    #[test]
    fn a_placement_is_logged_with_each_ranks_share() {
        assert_eq!(
            describe_placement("qwen", &placed(&[("executor-0", 40)])),
            "Placed model 'qwen' on executor 'executor-0' (40.0 GiB)."
        );
        assert_eq!(
            describe_placement("glm", &placed(&[("a", 40), ("b", 30)])),
            "Placed model 'glm' on 2 executors: 'a' (rank 0, 40.0 GiB) and 'b' (rank 1, 30.0 GiB)."
        );
        assert_eq!(
            describe_placement("deepseek", &placed(&[("a", 70), ("b", 70), ("c", 60)])),
            "Placed model 'deepseek' on 3 executors: 'a' (rank 0, 70.0 GiB), 'b' (rank 1, 70.0 GiB) and 'c' (rank 2, 60.0 GiB)."
        );
        let on_cpu = Placed {
            on_cpu: true,
            ..placed(&[("executor-1", 1)])
        };
        assert_eq!(
            describe_placement("stub", &on_cpu),
            "Placed model 'stub' on executor 'executor-1', to run on its CPU: the cluster's executors have no GPU."
        );
    }

    #[test]
    fn a_link_is_lost_when_rank_zero_reports_it_for_the_placement_in_force() {
        let placed = BTreeMap::from([("glm".to_string(), placed(&[("a", 60), ("b", 60)]))]);
        let group = |rank_zero: HeldModel| ModelGroup {
            sequence: rank_zero.sequence,
            ranks: vec![
                GroupRank {
                    rank: 0,
                    host: "a".to_string(),
                    executor: Some("a".to_string()),
                    held: Some(rank_zero),
                },
                GroupRank {
                    rank: 1,
                    host: "b".to_string(),
                    executor: Some("b".to_string()),
                    held: Some(HeldModel {
                        model: "glm".to_string(),
                        sequence: 1,
                        rank: 1,
                        ..HeldModel::default()
                    }),
                },
            ],
        };
        let rank_zero = |sequence: u64, lost_rank: bool| HeldModel {
            model: "glm".to_string(),
            sequence,
            rank: 0,
            lost_rank,
            ..HeldModel::default()
        };
        assert_eq!(
            lost_links(&placed, |_| Some(group(rank_zero(1, true)))),
            BTreeSet::from(["glm".to_string()])
        );
        assert_eq!(
            lost_links(&placed, |_| Some(group(rank_zero(1, false)))),
            BTreeSet::new(),
            "rank 0 serves with every rank"
        );
        assert_eq!(
            lost_links(&placed, |_| Some(group(rank_zero(0, true)))),
            BTreeSet::new(),
            "a loss reported for an earlier placement, which the model is placed again after"
        );
        assert_eq!(
            lost_links(&placed, |_| None),
            BTreeSet::new(),
            "no rank reports yet"
        );
    }

    #[test]
    fn a_model_that_fits_nowhere_says_what_it_needs_and_what_is_offered() {
        let no_fit = NoFit {
            need: 120 * GIB,
            available: 70 * GIB,
        };
        assert_eq!(
            no_fit_message("glm", no_fit, None),
            "Model 'glm' needs 120.0 GiB of GPU memory for its weights, and the cluster's executors offer 70.0 GiB. Add executors with GPUs, or load a smaller quantization of the model."
        );

        let footprint = GgufFootprint {
            weights: 112 * GIB,
            kv_cache: Some(8 * GIB),
            context: 32_768,
            smaller: Some(("UD-Q2_K_XL".to_string(), 68 * GIB)),
        };
        assert_eq!(
            no_fit_message("glm", no_fit, Some(&footprint)),
            "Model 'glm' needs 120.0 GiB of GPU memory: 112.0 GiB for its weights and 8.0 GiB for the KV cache of its 32768-token context, and the cluster's executors offer 70.0 GiB. Add executors with GPUs, or load the next smaller quantization of the model, UD-Q2_K_XL, which needs 68.0 GiB."
        );

        // a header that does not size the cache, and no smaller quantization
        let unsized_cache = GgufFootprint {
            kv_cache: None,
            smaller: None,
            ..footprint
        };
        assert_eq!(
            no_fit_message("glm", no_fit, Some(&unsized_cache)),
            no_fit_message("glm", no_fit, None)
        );
    }

    fn registry() -> Arc<runtime_cluster::ExecutorRegistry> {
        let state = Arc::new(runtime_cluster::ClusterStateStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "",
        ));
        Arc::new(runtime_cluster::ExecutorRegistry::new(
            Arc::new(runtime_cluster::PartitionStore::accelerations(Arc::clone(
                &state,
            ))),
            Arc::new(runtime_cluster::PartitionStore::catalog(state)),
        ))
    }

    fn loaded(model: &str, rank: u32, ranks: &[&str]) -> HeldModel {
        let mut held = HeldModel {
            model: model.to_string(),
            sequence: 1,
            rank,
            ranks: ranks.iter().map(ToString::to_string).collect(),
            ..HeldModel::default()
        };
        held.set_state(HeldModelState::Ready);
        held
    }

    #[tokio::test]
    async fn each_executor_of_a_loaded_placement_is_asked_once_and_a_failed_ask_is_retried() {
        let registry = registry();
        let (to_a, mut at_a) = tokio::sync::mpsc::channel(8);
        registry.register("a".to_string(), "", None, to_a).await;
        let (to_b, at_b) = tokio::sync::mpsc::channel(8);
        registry.register("b".to_string(), "", None, to_b).await;
        // b's control stream closed
        drop(at_b);
        for (executor, models) in [
            (
                "a",
                vec![loaded("glm", 0, &["a", "b"]), loaded("qwen", 0, &["a"])],
            ),
            ("b", vec![loaded("glm", 1, &["a", "b"])]),
        ] {
            assert!(registry.record_held_models(executor, "", HeldModels { version: 1, models },));
        }
        let rt = Arc::new(crate::Runtime::builder().build().await);
        let mut placer = ModelPlacer::new(
            rt,
            Arc::clone(&registry),
            Arc::new(RwLock::new(HashMap::new())),
        );
        placer.last_sequence = 9;
        let mut placements = BTreeMap::from([
            ("glm".to_string(), placed(&[("a", 50), ("b", 50)])),
            ("qwen".to_string(), placed(&[("a", 4)])),
        ]);

        placer.ask_loaded_to_list_gpus(&mut placements).await;

        let Ok(SchedulerControlMessage {
            message: Some(Message::ListGpus(list)),
        }) = at_a.try_recv()
        else {
            panic!("a ListGpus to a");
        };
        assert_eq!(list.request, 9);
        assert!(at_a.try_recv().is_err(), "a is asked once for both models");
        assert_eq!(placements["qwen"].listed_after, 9);
        assert_eq!(
            placements["glm"].listed_after, 0,
            "b was not asked, so glm's share on b still counts as taken"
        );
    }

    #[tokio::test]
    async fn a_model_needs_its_weights_and_the_kv_cache_of_its_context() {
        let dir = tempfile::tempdir().expect("temp dir");
        let weights = dir.path().join("m-Q4_K_M.gguf");
        let header = crate::model::sized_gguf_header(28);
        let size = u64::try_from(header.len()).expect("a short header");
        std::fs::write(&weights, &header).expect("write the weights");
        let model =
            spicepod::component::model::Model::new(format!("file:{}", weights.display()), "m");
        let app = app::AppBuilder::new("placer")
            .with_model(model.clone())
            .build();
        let rt = Arc::new(crate::Runtime::builder().with_app(app).build().await);
        let state = Arc::new(runtime_cluster::ClusterStateStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "",
        ));
        state.bootstrap().await.expect("cluster state");
        let registry = Arc::new(runtime_cluster::ExecutorRegistry::new(
            Arc::new(runtime_cluster::PartitionStore::accelerations(Arc::clone(
                &state,
            ))),
            Arc::new(runtime_cluster::PartitionStore::catalog(state)),
        ));
        let mut placer = ModelPlacer::new(rt, registry, Arc::new(RwLock::new(HashMap::new())));

        let kv_cache = 28 * 8 * (128 + 128) * 2 * 8192;
        assert_eq!(
            placer.needs(&[model]).await,
            [("m".to_string(), size + kv_cache)]
        );
        assert_eq!(
            placer.footprints.get("m").map(|f| (f.kv_cache, f.context)),
            Some((Some(kv_cache), 8192))
        );
    }

    #[test]
    fn a_take_off_not_sent_is_sent_again_while_it_is_owed() {
        let take_off = |model: &str, executor: &str| Instruction {
            executor: executor.to_string(),
            model: model.to_string(),
            rank: 0,
            ranks: Vec::new(),
        };
        let unsent: BTreeSet<(String, String)> = [
            ("glm", "gone"),
            ("glm", "held"),
            ("glm", "instructed"),
            ("glm", "owed"),
        ]
        .iter()
        .map(|&(model, executor)| (model.to_string(), executor.to_string()))
        .collect();
        let reported: HashMap<String, runtime_proto::GpuInventory> = ["held", "instructed", "owed"]
            .iter()
            .map(|executor| {
                (
                    (*executor).to_string(),
                    runtime_proto::GpuInventory::default(),
                )
            })
            .collect();
        let placed = BTreeMap::from([("glm".to_string(), placed(&[("held", 40)]))]);
        let instructions = with_unsent_take_offs(
            vec![take_off("glm", "instructed")],
            unsent,
            &placed,
            &reported,
        );
        assert_eq!(
            instructions,
            [take_off("glm", "instructed"), take_off("glm", "owed")],
            "not to an executor that left, holds the model again, or has an instruction for it"
        );
    }

    #[test]
    fn the_scheduler_with_the_lowest_address_places() {
        let peers = |addresses: &[&str]| -> Vec<String> {
            addresses.iter().map(ToString::to_string).collect()
        };
        assert!(places("10.0.0.1:50051", &peers(&[])), "a scheduler alone");
        assert!(places(
            "10.0.0.1:50051",
            &peers(&["10.0.0.1:50051", "10.0.0.2:50051"])
        ));
        assert!(!places(
            "10.0.0.2:50051",
            &peers(&["10.0.0.1:50051", "10.0.0.2:50051"])
        ));
    }

    #[test]
    fn a_sequence_grows_and_starts_from_the_time() {
        let none = HashMap::new();
        assert_eq!(next_sequence(0, &none, 1_000), 1_000);
        assert_eq!(next_sequence(1_000, &none, 1_000), 1_001);
        assert_eq!(
            next_sequence(5_000, &none, 1_000),
            5_001,
            "a clock that steps back does not reuse a sequence"
        );
        let listed = HashMap::from([
            (
                "a".to_string(),
                GpuInventory {
                    listed_for: 7_000,
                    ..GpuInventory::default()
                },
            ),
            ("b".to_string(), GpuInventory::default()),
        ]);
        assert_eq!(
            next_sequence(5_000, &listed, 1_000),
            7_001,
            "a request another scheduler sent, with a clock ahead, is not reused"
        );
    }

    #[test]
    fn a_placement_goes_out_with_its_rank_and_sequence() {
        let message = place_model_message(
            &Instruction {
                executor: "b".to_string(),
                model: "glm".to_string(),
                rank: 1,
                ranks: vec!["10.0.0.1".to_string(), "10.0.0.2".to_string()],
            },
            42,
        );
        let Some(Message::PlaceModel(place)) = message.message else {
            panic!("a PlaceModel message");
        };
        assert_eq!(place.model, "glm");
        assert_eq!(place.rank, 1);
        assert_eq!(place.ranks, ["10.0.0.1", "10.0.0.2"]);
        assert_eq!(place.sequence, 42);
    }

    #[test]
    fn a_list_request_goes_out_with_its_number() {
        let Some(Message::ListGpus(list)) = list_gpus_message(42).message else {
            panic!("a ListGpus message");
        };
        assert_eq!(list.request, 42);
    }
}
