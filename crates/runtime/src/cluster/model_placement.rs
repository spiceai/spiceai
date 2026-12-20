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

use runtime_proto::PlaceModel;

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

/// The placements this executor took, by model name, and those it has yet to apply.
#[derive(Debug, Default)]
pub struct ModelPlacements {
    taken: parking_lot::RwLock<HashMap<String, ModelPlacement>>,
    applying: parking_lot::Mutex<Applying>,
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

    use super::{ModelPlacement, ModelPlacements, Taken};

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
