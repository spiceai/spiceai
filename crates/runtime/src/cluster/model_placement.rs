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

//! The models the scheduler placed on this executor, each with this executor's rank and where
//! every rank serves its GPUs. A model's loader reads its placement in place of the
//! `node_rank` and `nodes` params, which cluster mode refuses.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use llms::chat::{Chat, TokenLimits};
use runtime_cluster::{ModelGroup, RankState};
use runtime_proto::cluster_service_client::ClusterServiceClient;
use runtime_proto::{HeldModel, HeldModelState, PlaceModel};
use tonic::transport::Channel;

use crate::status::ComponentStatus;

/// Where the scheduler placed a model on this executor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelPlacement {
    /// This executor's rank. Rank 0 loads the weights and serves the model's requests.
    pub rank: usize,
    /// Where each rank serves its GPUs, in rank order.
    pub ranks: Vec<String>,
    /// Grows with each placement the scheduler makes.
    pub sequence: u64,
}

impl ModelPlacement {
    /// The number of executors the model is split across: 1 for a model that fits on one, and
    /// 0 for a model the scheduler took off this executor.
    #[must_use]
    pub fn world_size(&self) -> usize {
        self.ranks.len()
    }

    /// Whether the model is placed on this executor.
    #[must_use]
    pub fn is_placed(&self) -> bool {
        !self.ranks.is_empty()
    }

    /// Whether the model is split across executors, so that it loads as one rank of several.
    /// A model placed on this executor alone, or not placed here, loads on its own.
    #[must_use]
    pub fn is_split(&self) -> bool {
        self.world_size() > 1
    }

    /// The placement a scheduler's `PlaceModel` gives, with the model's name. A message with no
    /// ranks takes the model off this executor. A rank that names none of the ranks is refused.
    ///
    /// # Errors
    ///
    /// Returns the message to log when the rank names none of the ranks.
    pub fn from_message(message: PlaceModel) -> Result<(String, Self), String> {
        let PlaceModel {
            model,
            rank,
            ranks,
            sequence,
        } = message;
        let rank = usize::try_from(rank).unwrap_or(usize::MAX);
        if !ranks.is_empty() && rank >= ranks.len() {
            return Err(format!(
                "The scheduler placed model '{model}' on this executor as rank {rank} of {}, which names no rank of it",
                ranks.len()
            ));
        }
        Ok((
            model,
            Self {
                rank,
                ranks,
                sequence,
            },
        ))
    }
}

/// What [`ModelPlacements::take`] did with a placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Taken {
    /// The model's first placement here, or one that moves it.
    Changed,
    /// The placement the model already has, sent again.
    Unchanged,
    /// Older than the placement taken last, which stays.
    Stale,
}

/// Whether a cluster executor loads a model that the scheduler places (a local GGUF model),
/// given its `placement` on this executor: only once the scheduler placed it here, alone or as
/// one rank of several. Until then, and once the scheduler takes it off, it does not load.
#[must_use]
pub fn loads_here(placement: Option<&ModelPlacement>) -> bool {
    placement.is_some_and(ModelPlacement::is_placed)
}

/// The connection this executor sends each request for a model it does not serve as rank 0
/// through: the scheduler's cluster service, which forwards it to the executor that does.
#[derive(Debug, Clone)]
pub struct SchedulerLink {
    /// The id this executor registered with the scheduler under.
    pub executor_id: String,
    pub client: ClusterServiceClient<Channel>,
}

/// The placements this executor took, by model name, those it has yet to apply, the models it
/// serves as rank 0 to the schedulers that forward their requests, and the link to the scheduler
/// it sends the requests for the other models through.
#[derive(Debug, Default)]
pub struct ModelPlacements {
    taken: parking_lot::RwLock<HashMap<String, ModelPlacement>>,
    applying: parking_lot::Mutex<Applying>,
    served: ServedModels,
    scheduler: parking_lot::RwLock<Option<SchedulerLink>>,
    /// By model: the load of it as rank 0 of a split in force, and whether that load lost a rank.
    splits: parking_lot::RwLock<HashMap<String, SplitLoad>>,
    split_generation: AtomicU64,
    /// The version of the last report of the models this executor holds.
    held_version: AtomicU64,
    /// Held while a report is built and sent, so a report never carries an older state than the
    /// one before it.
    reporting: tokio::sync::Mutex<()>,
}

/// A load of a model as rank 0 of a split: a rank it loses is told under its `generation`.
#[derive(Debug, Default, Clone, Copy)]
struct SplitLoad {
    generation: u64,
    lost: bool,
}

/// Each model this executor loaded as rank 0 of its placement, without the runtime tools and
/// request defaults that the forwarding scheduler applies.
#[derive(Default)]
struct ServedModels(parking_lot::RwLock<HashMap<String, Arc<dyn Chat>>>);

impl std::fmt::Debug for ServedModels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.read().keys()).finish()
    }
}

/// The sequences of the placements in progress, each with how many there are (one round sends
/// all its placements with one sequence), and the highest sequence received.
#[derive(Debug, Default)]
struct Applying {
    in_progress: BTreeMap<u64, usize>,
    received: u64,
}

impl ModelPlacements {
    /// Takes `placement` for `model` unless the placement taken last is newer: placements can
    /// arrive out of order on several schedulers' streams.
    pub fn take(&self, model: &str, placement: ModelPlacement) -> Taken {
        let mut placements = self.taken.write();
        match placements.get(model) {
            Some(last) if last.sequence > placement.sequence => Taken::Stale,
            Some(last) if last.rank == placement.rank && last.ranks == placement.ranks => {
                if let Some(last) = placements.get_mut(model) {
                    last.sequence = placement.sequence;
                }
                Taken::Unchanged
            }
            _ => {
                placements.insert(model.to_string(), placement);
                Taken::Changed
            }
        }
    }

    /// The placement of `model` taken last, if any.
    #[must_use]
    pub fn get(&self, model: &str) -> Option<ModelPlacement> {
        self.taken.read().get(model).cloned()
    }

    /// Every model placed on this executor now, with its placement, by name.
    #[must_use]
    pub fn placed(&self) -> BTreeMap<String, ModelPlacement> {
        self.taken
            .read()
            .iter()
            .filter(|(_, placement)| placement.is_placed())
            .map(|(model, placement)| (model.clone(), placement.clone()))
            .collect()
    }

    /// Serves `chat` as `model` to the schedulers that forward its requests here.
    pub fn serve(&self, model: &str, chat: Arc<dyn Chat>) {
        self.served.0.write().insert(model.to_string(), chat);
    }

    /// Stops serving `model` to the schedulers.
    pub fn stop_serving(&self, model: &str) {
        self.served.0.write().remove(model);
    }

    /// The model this executor serves as `model` to the schedulers, if it loaded it as rank 0.
    #[must_use]
    pub fn served(&self, model: &str) -> Option<Arc<dyn Chat>> {
        self.served.0.read().get(model).cloned()
    }

    /// Sends the requests for the models this executor does not serve through `link`.
    pub fn link_scheduler(&self, link: SchedulerLink) {
        *self.scheduler.write() = Some(link);
    }

    /// The link to send a request for a model this executor does not serve through, once the
    /// executor has the scheduler's app.
    #[must_use]
    pub fn scheduler_link(&self) -> Option<SchedulerLink> {
        self.scheduler.read().clone()
    }

    /// The version of the next report of the models this executor holds: greater than every one
    /// before.
    pub fn next_held_version(&self) -> u64 {
        self.held_version.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Starts a load of `model` as rank 0 of a split, and returns the generation a rank the
    /// load loses is told under ([`Self::lose`]).
    pub fn split_loading(&self, model: &str) -> u64 {
        let generation = self.split_generation.fetch_add(1, Ordering::Relaxed) + 1;
        self.splits.write().insert(
            model.to_string(),
            SplitLoad {
                generation,
                lost: false,
            },
        );
        generation
    }

    /// Records that the load of `model` under `generation` lost a rank. False when a later load
    /// of the model started since, or the loss is recorded already.
    pub fn lose(&self, model: &str, generation: u64) -> bool {
        let mut splits = self.splits.write();
        match splits.get_mut(model) {
            Some(split) if split.generation == generation && !split.lost => {
                split.lost = true;
                true
            }
            _ => false,
        }
    }

    /// Whether `model`, which this executor serves as rank 0 of a split, lost a rank: it fails
    /// every request until a placement loads it again.
    #[must_use]
    pub fn is_lost(&self, model: &str) -> bool {
        self.splits
            .read()
            .get(model)
            .is_some_and(|split| split.lost)
    }

    /// Clears the lost rank of `model` as a placement loads it again.
    pub fn reload(&self, model: &str) {
        if let Some(split) = self.splits.write().get_mut(model) {
            split.lost = false;
        }
    }

    /// Held while a report of the models this executor holds is built and sent.
    pub async fn reporting(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.reporting.lock().await
    }
}

/// What this executor reports of `model`, placed here by `placement`, by its `status` (`None`
/// before the app that names it loads): ready, failed with the error it gave, or else loading.
/// A model placed here that is not loaded yet loads soon. `limits` are those of the model
/// this executor serves as rank 0, and `lost_rank` whether it lost another rank of its split.
#[must_use]
pub fn held_model(
    model: &str,
    placement: &ModelPlacement,
    status: Option<&ComponentStatus>,
    limits: Option<TokenLimits>,
    lost_rank: bool,
) -> HeldModel {
    let (state, error) = match status {
        Some(ComponentStatus::Ready) => (HeldModelState::Ready, String::new()),
        Some(ComponentStatus::Error(message)) => (
            HeldModelState::Error,
            message
                .clone()
                .unwrap_or_else(|| "The model failed to load.".to_string()),
        ),
        _ => (HeldModelState::Loading, String::new()),
    };
    let mut held = HeldModel {
        model: model.to_string(),
        sequence: placement.sequence,
        rank: u32::try_from(placement.rank).unwrap_or(u32::MAX),
        ranks: placement.ranks.clone(),
        error,
        context_window: limits.and_then(|limits| limits.context_window),
        max_output_tokens: limits.and_then(|limits| limits.max_output_tokens),
        lost_rank,
        ..HeldModel::default()
    };
    held.set_state(state);
    held
}

/// The status, on a scheduler, of a model it forwards to its rank 0: ready once the executor
/// of each rank of its placement reports that rank ready, failed when one reports a failed load,
/// or the reason the placer could not place it (`unplaced`) when no executor holds it.
#[must_use]
pub fn forwarded_status(
    model: &str,
    group: Option<&ModelGroup>,
    unplaced: Option<String>,
) -> ComponentStatus {
    let Some(group) = group else {
        return unplaced.map_or(
            ComponentStatus::Initializing,
            ComponentStatus::error_with_message,
        );
    };
    match group.not_ready() {
        None => ComponentStatus::Ready,
        Some(rank) if rank.state() == RankState::Error => {
            let executor = rank.executor.as_deref().unwrap_or_default();
            let error = rank.held.as_ref().map_or("", |held| held.error.as_str());
            ComponentStatus::error_with_message(if rank.rank == 0 {
                format!("Model '{model}' failed to load on executor '{executor}': {error}")
            } else {
                format!(
                    "Model '{model}' failed to load rank {} on executor '{executor}': {error}",
                    rank.rank
                )
            })
        }
        Some(_) => ComponentStatus::Initializing,
    }
}

impl ModelPlacements {
    /// The token limits of each model this executor serves, for its report.
    pub(crate) async fn served_limits(&self, model: &str) -> Option<TokenLimits> {
        let chat = self.served(model)?;
        Some(chat.token_limits().await)
    }

    /// Records that a placement sent with `sequence` is being applied. Each call is ended by
    /// one call to [`Self::applied`].
    pub fn applying(&self, sequence: u64) {
        let mut applying = self.applying.lock();
        *applying.in_progress.entry(sequence).or_default() += 1;
        applying.received = applying.received.max(sequence);
    }

    /// Records that a placement sent with `sequence` is applied: its model loaded, or was taken
    /// off, or needed neither.
    pub fn applied(&self, sequence: u64) {
        let mut applying = self.applying.lock();
        if let Some(count) = applying.in_progress.get_mut(&sequence) {
            *count -= 1;
            if *count == 0 {
                applying.in_progress.remove(&sequence);
            }
        }
    }

    /// The highest sequence up to which every placement this executor received is applied: 0
    /// before the first. The schedulers count the memory of a placement sent with a higher
    /// sequence as taken, though this executor's GPUs may not show it yet.
    #[must_use]
    pub fn applied_sequence(&self) -> u64 {
        let applying = self.applying.lock();
        applying
            .in_progress
            .first_key_value()
            .map_or(applying.received, |(oldest, _)| oldest.saturating_sub(1))
    }
}

#[cfg(test)]
mod tests {
    use runtime_proto::PlaceModel;

    use std::collections::BTreeMap;

    use llms::chat::TokenLimits;
    use runtime_cluster::{GroupRank, ModelGroup};
    use runtime_proto::{HeldModel, HeldModelState};

    use super::{ModelPlacement, ModelPlacements, Taken, forwarded_status, held_model, loads_here};
    use crate::status::ComponentStatus;

    fn placement(rank: usize, ranks: &[&str], sequence: u64) -> ModelPlacement {
        ModelPlacement {
            rank,
            ranks: ranks.iter().map(ToString::to_string).collect(),
            sequence,
        }
    }

    #[test]
    fn a_placement_names_a_rank_of_the_model() {
        let message = |rank: u32, ranks: &[&str]| PlaceModel {
            model: "glm".to_string(),
            rank,
            ranks: ranks.iter().map(ToString::to_string).collect(),
            sequence: 7,
        };
        assert_eq!(
            ModelPlacement::from_message(message(1, &["10.0.0.1", "10.0.0.2"])),
            Ok((
                "glm".to_string(),
                placement(1, &["10.0.0.1", "10.0.0.2"], 7)
            ))
        );
        assert_eq!(
            ModelPlacement::from_message(message(2, &["10.0.0.1", "10.0.0.2"])),
            Err("The scheduler placed model 'glm' on this executor as rank 2 of 2, which names no rank of it".to_string())
        );
        let unplaced = ModelPlacement::from_message(message(0, &[]))
            .expect("no ranks takes the model off this executor");
        assert_eq!(unplaced, ("glm".to_string(), placement(0, &[], 7)));
        assert!(!unplaced.1.is_placed());
    }

    #[test]
    fn an_older_placement_never_replaces_a_newer_one() {
        let placements = ModelPlacements::default();
        assert_eq!(
            placements.take("glm", placement(0, &["a", "b"], 2)),
            Taken::Changed
        );
        assert_eq!(
            placements.take("glm", placement(1, &["b", "a"], 1)),
            Taken::Stale,
            "an older placement, from another scheduler's stream"
        );
        assert_eq!(
            placements.take("glm", placement(0, &["a", "b"], 3)),
            Taken::Unchanged,
            "the same placement, sent again"
        );
        assert_eq!(
            placements.take("glm", placement(0, &["a", "c"], 4)),
            Taken::Changed
        );
        assert_eq!(placements.get("glm"), Some(placement(0, &["a", "c"], 4)));
        assert_eq!(placements.get("qwen"), None);
    }

    #[test]
    fn an_executor_loads_a_placed_model_only_where_the_scheduler_placed_it() {
        assert!(!loads_here(None), "not placed yet");
        assert!(
            !loads_here(Some(&placement(0, &[], 4))),
            "taken off this executor"
        );
        assert!(
            loads_here(Some(&placement(0, &["a"], 4))),
            "placed here alone"
        );
        assert!(
            loads_here(Some(&placement(1, &["a", "b"], 4))),
            "one rank of several"
        );
    }

    #[test]
    fn a_split_loses_a_rank_once_for_its_load_and_loads_again() {
        let placements = ModelPlacements::default();
        assert!(!placements.lose("glm", 1), "nothing loads the model yet");
        let first = placements.split_loading("glm");
        assert!(!placements.is_lost("glm"));
        assert!(placements.lose("glm", first));
        assert!(placements.is_lost("glm"));
        assert!(!placements.lose("glm", first), "a loss is recorded once");

        placements.reload("glm");
        assert!(!placements.is_lost("glm"), "a placement loads it again");
        let second = placements.split_loading("glm");
        assert_ne!(first, second);
        assert!(
            !placements.lose("glm", first),
            "a loss told by the earlier load does not fail the later one"
        );
        assert!(!placements.is_lost("glm"));
        assert!(placements.lose("glm", second));
    }

    #[test]
    fn an_executor_reports_each_model_placed_on_it_as_ready_failed_or_loading() {
        let split = placement(1, &["a", "b"], 9);
        let ready = held_model("glm", &split, Some(&ComponentStatus::Ready), None, false);
        assert_eq!(ready.state(), HeldModelState::Ready);
        assert_eq!((ready.sequence, ready.rank), (9, 1));
        assert_eq!(ready.ranks, ["a", "b"]);

        let failed = held_model(
            "glm",
            &split,
            Some(&ComponentStatus::error_with_message("out of memory")),
            None,
            false,
        );
        assert_eq!(failed.state(), HeldModelState::Error);
        assert_eq!(failed.error, "out of memory");
        assert!(!failed.lost_rank, "a failed load lost no rank");

        let lost = held_model(
            "glm",
            &placement(0, &["a", "b"], 9),
            Some(&ComponentStatus::error_with_message(
                "Model 'glm' lost rank 1",
            )),
            None,
            true,
        );
        assert_eq!(
            (lost.state(), lost.lost_rank),
            (HeldModelState::Error, true)
        );

        for loading in [
            None,
            Some(ComponentStatus::Initializing),
            Some(ComponentStatus::Refreshing),
            Some(ComponentStatus::Disabled),
        ] {
            assert_eq!(
                held_model("glm", &split, loading.as_ref(), None, false).state(),
                HeldModelState::Loading,
                "{loading:?}: placed here, so it loads"
            );
        }

        let limits = TokenLimits {
            context_window: Some(40_960),
            max_output_tokens: None,
        };
        let served = held_model(
            "qwen",
            &placement(0, &["a"], 3),
            Some(&ComponentStatus::Ready),
            Some(limits),
            false,
        );
        assert_eq!(served.context_window, Some(40_960));
        assert_eq!(served.max_output_tokens, None);
    }

    #[test]
    fn a_forwarded_model_is_ready_once_each_rank_of_its_placement_is() {
        let rank = |rank: usize, executor: Option<&str>, state, error: &str| {
            let held = executor.map(|_| {
                let mut held = HeldModel {
                    model: "qwen".to_string(),
                    error: error.to_string(),
                    ..HeldModel::default()
                };
                held.set_state(state);
                held
            });
            GroupRank {
                rank,
                host: format!("10.0.0.{rank}"),
                executor: executor.map(str::to_string),
                held,
            }
        };
        let group = |ranks: Vec<GroupRank>| ModelGroup { sequence: 3, ranks };
        assert_eq!(
            forwarded_status("qwen", None, None),
            ComponentStatus::Initializing
        );
        assert_eq!(
            forwarded_status("qwen", None, Some("needs 9 GiB".to_string())),
            ComponentStatus::error_with_message("needs 9 GiB")
        );
        let loading = group(vec![rank(0, Some("e1"), HeldModelState::Loading, "")]);
        assert_eq!(
            forwarded_status("qwen", Some(&loading), None),
            ComponentStatus::Initializing
        );
        let alone = group(vec![rank(0, Some("e1"), HeldModelState::Ready, "")]);
        assert_eq!(
            forwarded_status("qwen", Some(&alone), None),
            ComponentStatus::Ready
        );
        let failed = group(vec![rank(0, Some("e1"), HeldModelState::Error, "bad file")]);
        assert_eq!(
            forwarded_status("qwen", Some(&failed), None),
            ComponentStatus::error_with_message(
                "Model 'qwen' failed to load on executor 'e1': bad file"
            )
        );
        let split = group(vec![
            rank(0, Some("e1"), HeldModelState::Ready, ""),
            rank(1, Some("e2"), HeldModelState::Ready, ""),
        ]);
        assert_eq!(
            forwarded_status("qwen", Some(&split), None),
            ComponentStatus::Ready
        );
        let lost = group(vec![
            rank(0, Some("e1"), HeldModelState::Ready, ""),
            rank(1, None, HeldModelState::Unspecified, ""),
        ]);
        assert_eq!(
            forwarded_status("qwen", Some(&lost), None),
            ComponentStatus::Initializing,
            "rank 0 is ready, and rank 1's executor left"
        );
        let rank_failed = group(vec![
            rank(0, Some("e1"), HeldModelState::Ready, ""),
            rank(1, Some("e2"), HeldModelState::Error, "out of memory"),
        ]);
        assert_eq!(
            forwarded_status("qwen", Some(&rank_failed), None),
            ComponentStatus::error_with_message(
                "Model 'qwen' failed to load rank 1 on executor 'e2': out of memory"
            )
        );
    }

    #[test]
    fn a_report_of_the_held_models_is_newer_than_every_one_before() {
        let placements = ModelPlacements::default();
        let first = placements.next_held_version();
        assert!(placements.next_held_version() > first);
    }

    #[test]
    fn only_the_models_placed_here_now_are_listed() {
        let placements = ModelPlacements::default();
        placements.take("glm", placement(1, &["a", "b"], 2));
        placements.take("qwen", placement(0, &["a"], 2));
        placements.take("qwen", placement(0, &[], 3));
        assert_eq!(
            placements.placed(),
            BTreeMap::from([("glm".to_string(), placement(1, &["a", "b"], 2))])
        );
    }

    #[test]
    fn a_sequence_is_applied_once_every_placement_up_to_it_is() {
        let placements = ModelPlacements::default();
        assert_eq!(placements.applied_sequence(), 0);
        // Two models placed in one round, and a third in the next.
        placements.applying(5);
        placements.applying(5);
        placements.applying(9);
        placements.applied(9);
        assert_eq!(
            placements.applied_sequence(),
            4,
            "a load that ends first does not count one still in progress as applied"
        );
        placements.applied(5);
        assert_eq!(placements.applied_sequence(), 4);
        placements.applied(5);
        assert_eq!(placements.applied_sequence(), 9);
    }

    #[test]
    fn only_a_model_across_several_executors_is_split() {
        assert!(placement(1, &["a", "b"], 1).is_split());
        assert!(!placement(0, &["a"], 1).is_split());
        assert!(!placement(0, &[], 1).is_split());
    }
}
