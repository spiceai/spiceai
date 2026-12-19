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

//! Where the scheduler places a model that runs on GPUs: on one executor when one holds its
//! weights, or else split across the fewest executors whose GPUs hold them together.

use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;

use runtime_proto::Gpu;

/// The memory, in bytes, an executor's GPUs offer a model's weights.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    pub executor: String,
    pub bytes: u64,
}

/// What each executor offers: `budget` of each GPU's free memory, summed. `budget` leaves room
/// on a GPU for the context and compute buffers of what it holds, so each GPU keeps its own.
/// An executor without a GPU offers nothing.
#[must_use]
pub fn offers<S: BuildHasher>(
    gpus: &HashMap<String, Vec<Gpu>, S>,
    budget: impl Fn(u64) -> u64,
) -> Vec<Offer> {
    let mut offers: Vec<Offer> = gpus
        .iter()
        .map(|(executor, gpus)| Offer {
            executor: executor.clone(),
            bytes: gpus
                .iter()
                .map(|gpu| budget(gpu.free_bytes))
                .fold(0, u64::saturating_add),
        })
        .collect();
    offers.sort_by(|a, b| a.executor.cmp(&b.executor));
    offers
}

/// Where a model goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// The executors that hold the model, in rank order. A model that fits on one executor has
    /// one. Rank 0, the executor that offers the most, serves the model's requests.
    Placed(Vec<String>),
    /// No set of executors holds the model: its weights need `need` bytes, and all the
    /// executors together offer `available` once the models placed before it take theirs.
    NoFit { need: u64, available: u64 },
}

/// Places `models`, each a name and the bytes its weights need, on the executors that make
/// `offers`, and returns each model's placement in the order `models` gives them.
///
/// The largest model is placed first, so a smaller one never takes the room a larger one
/// needs. A model that fits on one executor goes to the one that offers the least that still
/// holds it, which leaves larger offers for larger models. A model that fits on none is split
/// across the fewest executors, those that offer the most, and each holds a share of the
/// weights in proportion to its offer. A model placed takes its bytes from its executors'
/// offers before the next is placed.
#[must_use]
pub fn place(models: &[(String, u64)], offers: &[Offer]) -> Vec<(String, Placement)> {
    let mut left: BTreeMap<String, u64> = offers
        .iter()
        .filter(|offer| offer.bytes > 0)
        .map(|offer| (offer.executor.clone(), offer.bytes))
        .collect();
    let mut order: Vec<usize> = (0..models.len()).collect();
    order.sort_by(|&a, &b| {
        models[b]
            .1
            .cmp(&models[a].1)
            .then_with(|| models[a].0.cmp(&models[b].0))
    });
    let mut placements: Vec<Option<Placement>> = vec![None; models.len()];
    for index in order {
        let need = models[index].1;
        placements[index] = Some(place_one(need, &mut left));
    }
    models
        .iter()
        .zip(placements)
        .map(|((name, _), placement)| {
            (
                name.clone(),
                placement.unwrap_or(Placement::NoFit {
                    need: 0,
                    available: 0,
                }),
            )
        })
        .collect()
}

fn place_one(need: u64, left: &mut BTreeMap<String, u64>) -> Placement {
    let best_fit = left
        .iter()
        .filter(|&(_, &bytes)| bytes >= need)
        .min_by_key(|&(executor, &bytes)| (bytes, executor.clone()))
        .map(|(executor, _)| executor.clone());
    if let Some(executor) = best_fit {
        if let Some(bytes) = left.get_mut(&executor) {
            *bytes -= need;
        }
        return Placement::Placed(vec![executor]);
    }

    let mut largest: Vec<(String, u64)> = left
        .iter()
        .map(|(executor, &bytes)| (executor.clone(), bytes))
        .collect();
    largest.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut chosen = Vec::new();
    let mut held: u64 = 0;
    for (executor, bytes) in largest {
        if held >= need {
            break;
        }
        held = held.saturating_add(bytes);
        chosen.push((executor, bytes));
    }
    if held < need {
        return Placement::NoFit {
            need,
            available: held,
        };
    }

    // Each takes a share in proportion to its offer; rank 0 also takes what rounding leaves.
    let mut taken: u64 = 0;
    for (executor, bytes) in chosen.iter().skip(1) {
        let share = u64::try_from(u128::from(need) * u128::from(*bytes) / u128::from(held))
            .unwrap_or(*bytes)
            .min(*bytes);
        taken += share;
        if let Some(left) = left.get_mut(executor) {
            *left -= share;
        }
    }
    if let Some((head, _)) = chosen.first()
        && let Some(left) = left.get_mut(head)
    {
        *left = left.saturating_sub(need - taken);
    }
    Placement::Placed(chosen.into_iter().map(|(executor, _)| executor).collect())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use runtime_proto::Gpu;

    use super::{Offer, Placement, offers, place};

    const GIB: u64 = 1 << 30;

    fn offer(executor: &str, gib: u64) -> Offer {
        Offer {
            executor: executor.to_string(),
            bytes: gib * GIB,
        }
    }

    fn model(name: &str, gib: u64) -> (String, u64) {
        (name.to_string(), gib * GIB)
    }

    fn placed(executors: &[&str]) -> Placement {
        Placement::Placed(executors.iter().map(ToString::to_string).collect())
    }

    #[test]
    fn a_model_that_fits_on_one_executor_goes_to_the_smallest_that_holds_it() {
        let offers = [offer("a", 70), offer("b", 20), offer("c", 40)];
        assert_eq!(
            place(&[model("qwen", 18)], &offers),
            vec![("qwen".to_string(), placed(&["b"]))]
        );
        assert_eq!(
            place(&[model("qwen", 30)], &offers),
            vec![("qwen".to_string(), placed(&["c"]))]
        );
    }

    #[test]
    fn a_model_no_executor_holds_is_split_across_the_fewest_largest_first() {
        let offers = [
            offer("a", 70),
            offer("b", 70),
            offer("c", 70),
            offer("d", 20),
        ];
        // two of the 70s hold 120; rank 0 offers the most, ties by name
        assert_eq!(
            place(&[model("glm", 120)], &offers),
            vec![("glm".to_string(), placed(&["a", "b"]))]
        );
        assert_eq!(
            place(&[model("glm", 200)], &offers),
            vec![("glm".to_string(), placed(&["a", "b", "c"]))]
        );
    }

    #[test]
    fn a_model_the_executors_cannot_hold_says_what_it_needs_and_what_they_offer() {
        let offers = [offer("a", 70), offer("b", 70)];
        assert_eq!(
            place(&[model("deepseek", 400)], &offers),
            vec![(
                "deepseek".to_string(),
                Placement::NoFit {
                    need: 400 * GIB,
                    available: 140 * GIB
                }
            )]
        );
        assert_eq!(
            place(&[model("deepseek", 1)], &[]),
            vec![(
                "deepseek".to_string(),
                Placement::NoFit {
                    need: GIB,
                    available: 0
                }
            )]
        );
    }

    #[test]
    fn the_largest_model_is_placed_first_and_takes_its_room() {
        // listed small first: the small model would fit on any of them, but the large one,
        // placed first, takes the two largest, and the small one goes to the third
        assert_eq!(
            place(
                &[model("small", 15), model("large", 120)],
                &[offer("a", 70), offer("b", 70), offer("c", 30)]
            ),
            vec![
                ("small".to_string(), placed(&["c"])),
                ("large".to_string(), placed(&["a", "b"])),
            ]
        );
        // what the large model took is gone for the next: 10 GiB is left on each
        let offers = [offer("a", 70), offer("b", 70)];
        assert_eq!(
            place(&[model("large", 120), model("second", 30)], &offers),
            vec![
                ("large".to_string(), placed(&["a", "b"])),
                (
                    "second".to_string(),
                    Placement::NoFit {
                        need: 30 * GIB,
                        available: 20 * GIB
                    }
                ),
            ]
        );
    }

    #[test]
    fn an_executor_without_a_gpu_offers_nothing_and_holds_nothing() {
        let gpu = |free_gib: u64| Gpu {
            description: "NVIDIA H100 80GB HBM3".to_string(),
            total_bytes: 80 * GIB,
            free_bytes: free_gib * GIB,
        };
        let gpus = HashMap::from([
            ("cpu-only".to_string(), vec![]),
            ("eight".to_string(), vec![gpu(79); 8]),
            ("one".to_string(), vec![gpu(79)]),
        ]);
        // each GPU keeps 4 GiB for itself
        let offers = offers(&gpus, |free| free.saturating_sub(4 * GIB));
        assert_eq!(
            offers,
            vec![offer("cpu-only", 0), offer("eight", 600), offer("one", 75)]
        );
        assert_eq!(
            place(&[model("tiny", 1)], &[offer("cpu-only", 0)]),
            vec![(
                "tiny".to_string(),
                Placement::NoFit {
                    need: GIB,
                    available: 0
                }
            )]
        );
    }
}
