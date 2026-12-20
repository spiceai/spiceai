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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::BuildHasher;

use runtime_proto::{Gpu, GpuInventory, HeldModel};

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

/// The bytes of a model's weights one executor holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Share {
    pub executor: String,
    pub bytes: u64,
}

/// Where a model goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Placement {
    /// The executors that hold the model, in rank order, each with its share of the weights. A
    /// model that fits on one executor has one. Rank 0, the executor that offers the most, serves
    /// the model's requests.
    Placed(Vec<Share>),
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

/// A model the scheduler placed: its executors in rank order with their shares, the host each
/// rank serves its GPUs at, the bytes the model needs, the sequence the placement was sent
/// with, and whether it runs on its executor's CPU, in a cluster where no executor has a GPU.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placed {
    pub shares: Vec<Share>,
    pub hosts: Vec<String>,
    pub bytes: u64,
    pub sequence: u64,
    pub on_cpu: bool,
}

/// What one executor is told about one model: to hold it as `rank` of `ranks`, or, with no
/// ranks, to take it off.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instruction {
    pub executor: String,
    pub model: String,
    pub rank: u32,
    pub ranks: Vec<String>,
}

/// A model no set of executors holds: its weights need `need` bytes, and the executors offer
/// `available` once the models placed before it take theirs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoFit {
    pub need: u64,
    pub available: u64,
}

/// The placements after a replan, what to tell the executors, and the models that fit nowhere.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Plan {
    pub placed: BTreeMap<String, Placed>,
    /// By model, then executor.
    pub instructions: Vec<Instruction>,
    pub no_fit: BTreeMap<String, NoFit>,
}

/// Places `needs` (each a model and the bytes its weights need) again, given the placements
/// made before, what each executor `reported`, and the `hosts` of their Flight endpoints. A new
/// placement goes out with `sequence`.
///
/// A placement stays while the model needs the same bytes and each of its executors still
/// reports from the same host, so models do not move when free memory drops after they load.
///
/// When any executor reports a GPU, models run on GPUs only. The rest are placed by [`place`]
/// on what the executors offer: `budget` of each GPU's reported free memory, less the shares of
/// placements sent to the executor that it has not applied yet. A model that fits nowhere is
/// not placed, and is in [`Plan::no_fit`].
///
/// When no executor reports a GPU, each model runs on the CPU of one executor: the one that
/// holds the fewest models, ties going to the lowest executor id. Nothing is split, and no
/// memory is checked, as on a single node.
///
/// An executor without a Flight endpoint holds nothing. An executor that held a model placed
/// elsewhere now is told to take it off.
#[must_use]
pub fn replan<S: BuildHasher, T: BuildHasher>(
    needs: &[(String, u64)],
    placed: &BTreeMap<String, Placed>,
    reported: &HashMap<String, GpuInventory, S>,
    hosts: &HashMap<String, String, T>,
    budget: impl Fn(u64) -> u64,
    sequence: u64,
) -> Plan {
    let eligible: BTreeMap<&str, (&GpuInventory, &str)> = reported
        .iter()
        .filter_map(|(executor, inventory)| {
            hosts
                .get(executor)
                .map(|host| (executor.as_str(), (inventory, host.as_str())))
        })
        .collect();
    let on_cpu = reported.values().all(|inventory| inventory.gpus.is_empty());
    let mut offered: BTreeMap<String, u64> = eligible
        .iter()
        .map(|(&executor, (inventory, _))| {
            let bytes = inventory
                .gpus
                .iter()
                .map(|gpu| budget(gpu.free_bytes))
                .fold(0, u64::saturating_add);
            (executor.to_string(), bytes)
        })
        .collect();
    let need_of: BTreeMap<&str, u64> = needs
        .iter()
        .map(|(model, bytes)| (model.as_str(), *bytes))
        .collect();

    let mut plan = Plan::default();
    let mut take_off: BTreeSet<(String, String)> = BTreeSet::new();
    for (model, before) in placed {
        let holds = before
            .shares
            .iter()
            .zip(&before.hosts)
            .all(|(share, host)| {
                eligible
                    .get(share.executor.as_str())
                    .is_some_and(|(_, reported_host)| reported_host == host)
            });
        if holds && before.on_cpu == on_cpu && need_of.get(model.as_str()) == Some(&before.bytes) {
            for share in &before.shares {
                let applied = eligible
                    .get(share.executor.as_str())
                    .map_or(0, |(inventory, _)| inventory.applied_sequence);
                if before.sequence > applied
                    && let Some(offer) = offered.get_mut(&share.executor)
                {
                    *offer = offer.saturating_sub(share.bytes);
                }
            }
            plan.placed.insert(model.clone(), before.clone());
        } else {
            take_off.extend(
                before
                    .shares
                    .iter()
                    .filter(|share| reported.contains_key(&share.executor))
                    .map(|share| (model.clone(), share.executor.clone())),
            );
        }
    }

    let to_place: Vec<(String, u64)> = needs
        .iter()
        .filter(|(model, _)| !plan.placed.contains_key(model))
        .cloned()
        .collect();
    let placements: Vec<(String, Placement)> = if eligible.is_empty() {
        // No executor serves yet: nothing can be placed, and nothing is short of room.
        Vec::new()
    } else if on_cpu {
        place_on_cpus(&to_place, &plan.placed, &eligible)
    } else {
        let offers: Vec<Offer> = offered
            .into_iter()
            .map(|(executor, bytes)| Offer { executor, bytes })
            .collect();
        place(&to_place, &offers)
    };
    for (model, placement) in placements {
        match placement {
            Placement::Placed(shares) => {
                let hosts: Vec<String> = shares
                    .iter()
                    .map(|share| {
                        eligible
                            .get(share.executor.as_str())
                            .map_or_else(String::new, |(_, host)| (*host).to_string())
                    })
                    .collect();
                for (rank, share) in shares.iter().enumerate() {
                    take_off.remove(&(model.clone(), share.executor.clone()));
                    plan.instructions.push(Instruction {
                        executor: share.executor.clone(),
                        model: model.clone(),
                        rank: u32::try_from(rank).unwrap_or(u32::MAX),
                        ranks: hosts.clone(),
                    });
                }
                let bytes = need_of.get(model.as_str()).copied().unwrap_or_default();
                plan.placed.insert(
                    model,
                    Placed {
                        shares,
                        hosts,
                        bytes,
                        sequence,
                        on_cpu,
                    },
                );
            }
            Placement::NoFit { need, available } => {
                plan.no_fit.insert(model, NoFit { need, available });
            }
        }
    }
    plan.instructions
        .extend(take_off.into_iter().map(|(model, executor)| Instruction {
            executor,
            model,
            rank: 0,
            ranks: Vec::new(),
        }));
    plan.instructions
        .sort_by(|a, b| (&a.model, &a.executor).cmp(&(&b.model, &b.executor)));
    plan
}

/// Places each of `models` on the CPU of one of the `eligible` executors: the one that holds the
/// fewest of the models `kept` and those placed before it, ties going to the lowest executor id.
fn place_on_cpus(
    models: &[(String, u64)],
    kept: &BTreeMap<String, Placed>,
    eligible: &BTreeMap<&str, (&GpuInventory, &str)>,
) -> Vec<(String, Placement)> {
    let mut holding: BTreeMap<&str, usize> =
        eligible.keys().map(|&executor| (executor, 0)).collect();
    for placed in kept.values() {
        for share in &placed.shares {
            if let Some(count) = holding.get_mut(share.executor.as_str()) {
                *count += 1;
            }
        }
    }
    let mut placements = Vec::with_capacity(models.len());
    for (model, bytes) in models {
        let Some(executor) = holding
            .iter()
            .min_by(|(a, a_count), (b, b_count)| a_count.cmp(b_count).then_with(|| a.cmp(b)))
            .map(|(&executor, _)| executor)
        else {
            break;
        };
        if let Some(count) = holding.get_mut(executor) {
            *count += 1;
        }
        placements.push((
            model.clone(),
            Placement::Placed(vec![Share {
                executor: executor.to_string(),
                bytes: *bytes,
            }]),
        ));
    }
    placements
}

/// The executors that report holding one model, with what each reports, by the sequence of
/// the placement they hold.
type HoldersBySequence<'a> = BTreeMap<u64, Vec<(&'a str, &'a HeldModel)>>;

/// The placements that `held` (the models each executor reports holding, by executor) record,
/// for a scheduler that starts placing: each model's newest placement whose every rank an
/// executor reports, with the hosts its ranks named. A model gets its bytes from `needs`, or 0
/// when the app no longer has it, so that the next replan takes it off. Its shares split the
/// bytes evenly, the remainder going to rank 0.
#[must_use]
pub fn adopt<S: BuildHasher, T: BuildHasher>(
    held: &HashMap<String, Vec<HeldModel>, S>,
    reported: &HashMap<String, GpuInventory, T>,
    needs: &[(String, u64)],
) -> BTreeMap<String, Placed> {
    // By model, then sequence: each rank's executor.
    let mut by_model: BTreeMap<&str, HoldersBySequence<'_>> = BTreeMap::new();
    for (executor, models) in held {
        for model in models.iter().filter(|m| !m.ranks.is_empty()) {
            by_model
                .entry(model.model.as_str())
                .or_default()
                .entry(model.sequence)
                .or_default()
                .push((executor.as_str(), model));
        }
    }
    let mut adopted = BTreeMap::new();
    for (model, by_sequence) in by_model {
        let Some((&sequence, ranks)) = by_sequence.iter().next_back() else {
            continue;
        };
        let Some(hosts) = ranks.first().map(|(_, held)| held.ranks.clone()) else {
            continue;
        };
        let mut executors: Vec<Option<&str>> = vec![None; hosts.len()];
        let mut complete = true;
        for (executor, held) in ranks {
            match executors.get_mut(held.rank as usize) {
                Some(slot @ None) if held.ranks == hosts => *slot = Some(executor),
                _ => complete = false,
            }
        }
        let Some(executors) = executors.into_iter().collect::<Option<Vec<&str>>>() else {
            continue;
        };
        if !complete {
            continue;
        }
        let bytes = needs
            .iter()
            .find(|(name, _)| name == model)
            .map_or(0, |(_, bytes)| *bytes);
        let world = u64::try_from(executors.len()).unwrap_or(u64::MAX).max(1);
        let shares = executors
            .iter()
            .enumerate()
            .map(|(rank, executor)| Share {
                executor: (*executor).to_string(),
                bytes: bytes / world + if rank == 0 { bytes % world } else { 0 },
            })
            .collect();
        let on_cpu = executors.iter().all(|executor| {
            reported
                .get(*executor)
                .is_some_and(|inventory| inventory.gpus.is_empty())
        });
        adopted.insert(
            model.to_string(),
            Placed {
                shares,
                hosts,
                bytes,
                sequence,
                on_cpu,
            },
        );
    }
    adopted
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
        return Placement::Placed(vec![Share {
            executor,
            bytes: need,
        }]);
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
    let mut shares: Vec<Share> = Vec::with_capacity(chosen.len());
    let mut taken: u64 = 0;
    for (executor, bytes) in chosen.iter().skip(1) {
        let share = u64::try_from(u128::from(need) * u128::from(*bytes) / u128::from(held))
            .unwrap_or(*bytes)
            .min(*bytes);
        taken += share;
        if let Some(left) = left.get_mut(executor) {
            *left -= share;
        }
        shares.push(Share {
            executor: executor.clone(),
            bytes: share,
        });
    }
    if let Some((head, _)) = chosen.first() {
        if let Some(left) = left.get_mut(head) {
            *left = left.saturating_sub(need - taken);
        }
        shares.insert(
            0,
            Share {
                executor: head.clone(),
                bytes: need - taken,
            },
        );
    }
    Placement::Placed(shares)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use runtime_proto::Gpu;

    use std::collections::BTreeMap;

    use runtime_proto::GpuInventory;

    use runtime_proto::HeldModel;

    use super::{
        Instruction, NoFit, Offer, Placed, Placement, Share, adopt, offers, place, replan,
    };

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

    fn placed(shares: &[(&str, u64)]) -> Placement {
        Placement::Placed(
            shares
                .iter()
                .map(|&(executor, gib)| Share {
                    executor: executor.to_string(),
                    bytes: gib * GIB,
                })
                .collect(),
        )
    }

    fn executors(placement: &Placement) -> Vec<&str> {
        match placement {
            Placement::Placed(shares) => shares.iter().map(|s| s.executor.as_str()).collect(),
            Placement::NoFit { .. } => Vec::new(),
        }
    }

    #[test]
    fn a_model_that_fits_on_one_executor_goes_to_the_smallest_that_holds_it() {
        let offers = [offer("a", 70), offer("b", 20), offer("c", 40)];
        assert_eq!(
            place(&[model("qwen", 18)], &offers),
            vec![("qwen".to_string(), placed(&[("b", 18)]))]
        );
        assert_eq!(
            place(&[model("qwen", 30)], &offers),
            vec![("qwen".to_string(), placed(&[("c", 30)]))]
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
        // two of the 70s hold 120, each half; rank 0 offers the most, ties by name
        assert_eq!(
            place(&[model("glm", 120)], &offers),
            vec![("glm".to_string(), placed(&[("a", 60), ("b", 60)]))]
        );
        let three = place(&[model("glm", 200)], &offers);
        assert_eq!(executors(&three[0].1), ["a", "b", "c"]);
        let Placement::Placed(shares) = &three[0].1 else {
            unreachable!("placed above");
        };
        assert_eq!(
            shares.iter().map(|share| share.bytes).sum::<u64>(),
            200 * GIB,
            "the shares hold the whole model"
        );
        assert!(
            shares.iter().all(|share| share.bytes <= 70 * GIB),
            "no share is more than its executor offers"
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
                ("small".to_string(), placed(&[("c", 15)])),
                ("large".to_string(), placed(&[("a", 60), ("b", 60)])),
            ]
        );
        // what the large model took is gone for the next: 10 GiB is left on each
        let offers = [offer("a", 70), offer("b", 70)];
        assert_eq!(
            place(&[model("large", 120), model("second", 30)], &offers),
            vec![
                ("large".to_string(), placed(&[("a", 60), ("b", 60)])),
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

    fn inventory(free_gib: &[u64], applied_sequence: u64) -> GpuInventory {
        GpuInventory {
            gpus: free_gib
                .iter()
                .map(|&free| Gpu {
                    description: "NVIDIA H100 80GB HBM3".to_string(),
                    total_bytes: 80 * GIB,
                    free_bytes: free * GIB,
                })
                .collect(),
            applied_sequence,
        }
    }

    fn host(executor: &str) -> String {
        format!("{executor}.cluster")
    }

    /// Executors that each report GPUs with `free_gib` and applied `applied`, and serve Flight
    /// from their host.
    fn cluster(
        executors: &[(&str, &[u64], u64)],
    ) -> (HashMap<String, GpuInventory>, HashMap<String, String>) {
        let reported = executors
            .iter()
            .map(|&(executor, free, applied)| (executor.to_string(), inventory(free, applied)))
            .collect();
        let hosts = executors
            .iter()
            .map(|&(executor, _, _)| (executor.to_string(), host(executor)))
            .collect();
        (reported, hosts)
    }

    fn held(shares: &[(&str, u64)], gib: u64, sequence: u64) -> Placed {
        let Placement::Placed(shares) = placed(shares) else {
            unreachable!("placed gives a placement");
        };
        let hosts = shares.iter().map(|share| host(&share.executor)).collect();
        Placed {
            shares,
            hosts,
            bytes: gib * GIB,
            sequence,
            on_cpu: false,
        }
    }

    fn on_cpu(executor: &str, gib: u64, sequence: u64) -> Placed {
        Placed {
            on_cpu: true,
            ..held(&[(executor, gib)], gib, sequence)
        }
    }

    fn holding(model: &str, rank: u32, ranks: &[&str], sequence: u64) -> HeldModel {
        HeldModel {
            model: model.to_string(),
            sequence,
            rank,
            ranks: ranks.iter().map(|executor| host(executor)).collect(),
            ..HeldModel::default()
        }
    }

    fn told(executor: &str, model: &str, rank: u32, ranks: &[&str]) -> Instruction {
        Instruction {
            executor: executor.to_string(),
            model: model.to_string(),
            rank,
            ranks: ranks.iter().map(|executor| host(executor)).collect(),
        }
    }

    const NO_BUDGET: fn(u64) -> u64 = |free| free;

    #[test]
    fn a_placement_stays_while_its_executors_and_its_model_do() {
        // after the load, each reports less free memory, which would place the model elsewhere
        let (reported, hosts) = cluster(&[("a", &[10], 5), ("b", &[10], 5), ("c", &[70], 0)]);
        let before = BTreeMap::from([("glm".to_string(), held(&[("a", 60), ("b", 60)], 120, 5))]);
        let plan = replan(
            &[model("glm", 120)],
            &before,
            &reported,
            &hosts,
            NO_BUDGET,
            9,
        );
        assert_eq!(plan.placed, before);
        assert_eq!(plan.instructions, []);
        assert!(plan.no_fit.is_empty());
    }

    #[test]
    fn a_model_whose_executor_leaves_is_taken_off_the_rest_until_it_fits_again() {
        // b left; a still holds its share, so it offers 10 until it takes the model off
        let (reported, hosts) = cluster(&[("a", &[10], 5), ("c", &[70], 0)]);
        let before = BTreeMap::from([("glm".to_string(), held(&[("a", 60), ("b", 60)], 120, 5))]);
        let plan = replan(
            &[model("glm", 120)],
            &before,
            &reported,
            &hosts,
            NO_BUDGET,
            6,
        );
        assert_eq!(plan.instructions, [told("a", "glm", 0, &[])]);
        assert_eq!(
            plan.no_fit,
            BTreeMap::from([(
                "glm".to_string(),
                NoFit {
                    need: 120 * GIB,
                    available: 80 * GIB
                }
            )])
        );
        assert!(plan.placed.is_empty());

        // a took it off and reports its memory free again
        let (reported, hosts) = cluster(&[("a", &[70], 6), ("c", &[70], 0)]);
        let plan = replan(
            &[model("glm", 120)],
            &plan.placed,
            &reported,
            &hosts,
            NO_BUDGET,
            7,
        );
        assert_eq!(
            plan.instructions,
            [
                told("a", "glm", 0, &["a", "c"]),
                told("c", "glm", 1, &["a", "c"])
            ]
        );
        assert_eq!(
            plan.placed,
            BTreeMap::from([("glm".to_string(), held(&[("a", 60), ("c", 60)], 120, 7))])
        );
    }

    #[test]
    fn a_model_that_needs_other_bytes_is_placed_again() {
        // the Spicepod now names a larger quantization
        let (reported, hosts) = cluster(&[("a", &[30], 5), ("b", &[70], 0)]);
        let before = BTreeMap::from([("qwen".to_string(), held(&[("a", 40)], 40, 5))]);
        let plan = replan(
            &[model("qwen", 60)],
            &before,
            &reported,
            &hosts,
            NO_BUDGET,
            8,
        );
        assert_eq!(
            plan.instructions,
            [told("a", "qwen", 0, &[]), told("b", "qwen", 0, &["b"])]
        );
        assert_eq!(
            plan.placed,
            BTreeMap::from([("qwen".to_string(), held(&[("b", 60)], 60, 8))])
        );
    }

    #[test]
    fn a_model_no_longer_in_the_app_is_taken_off() {
        let (reported, hosts) = cluster(&[("a", &[30], 5)]);
        let before = BTreeMap::from([("qwen".to_string(), held(&[("a", 40)], 40, 5))]);
        let plan = replan(&[], &before, &reported, &hosts, NO_BUDGET, 6);
        assert_eq!(plan.instructions, [told("a", "qwen", 0, &[])]);
        assert!(plan.placed.is_empty());
    }

    #[test]
    fn a_share_sent_but_not_applied_yet_is_not_offered_again() {
        // `glm` went to a with sequence 5; a still reports its memory from before it loaded
        let before = BTreeMap::from([("glm".to_string(), held(&[("a", 40)], 40, 5))]);
        let needs = [model("glm", 40), model("qwen", 35)];
        let (pending, hosts) = cluster(&[("a", &[70], 4), ("b", &[20], 0)]);
        let plan = replan(&needs, &before, &pending, &hosts, NO_BUDGET, 6);
        assert_eq!(
            plan.instructions,
            [
                told("a", "qwen", 0, &["a", "b"]),
                told("b", "qwen", 1, &["a", "b"])
            ],
            "a offers 30, not 70, so qwen is split"
        );

        // once a applied it, its free memory holds glm already
        let (applied, hosts) = cluster(&[("a", &[30], 5), ("b", &[20], 0)]);
        let plan = replan(&needs, &before, &applied, &hosts, NO_BUDGET, 6);
        assert_eq!(
            plan.instructions,
            [
                told("a", "qwen", 0, &["a", "b"]),
                told("b", "qwen", 1, &["a", "b"])
            ]
        );
    }

    #[test]
    fn an_executor_without_a_flight_endpoint_holds_nothing() {
        let (reported, mut hosts) = cluster(&[("a", &[70], 0), ("b", &[70], 0)]);
        hosts.remove("b");
        let plan = replan(
            &[model("glm", 100)],
            &BTreeMap::new(),
            &reported,
            &hosts,
            NO_BUDGET,
            1,
        );
        assert_eq!(plan.instructions, []);
        assert_eq!(
            plan.no_fit["glm"],
            NoFit {
                need: 100 * GIB,
                available: 70 * GIB
            }
        );
    }

    #[test]
    fn a_cluster_without_gpus_runs_each_model_on_the_cpu_of_the_executor_with_fewest() {
        let (reported, hosts) = cluster(&[("b", &[], 0), ("a", &[], 0), ("c", &[], 0)]);
        // c already holds one: qwen goes to a, phi to b, and gemma, with all three holding one,
        // to a by its id
        let before = BTreeMap::from([("kept".to_string(), on_cpu("c", 4, 1))]);
        let needs = [
            model("kept", 4),
            model("qwen", 900),
            model("phi", 2),
            model("gemma", 3),
        ];
        let plan = replan(&needs, &before, &reported, &hosts, NO_BUDGET, 2);
        assert_eq!(
            plan.instructions,
            [
                told("a", "gemma", 0, &["a"]),
                told("b", "phi", 0, &["b"]),
                told("a", "qwen", 0, &["a"]),
            ],
            "never split, and no memory is checked"
        );
        assert!(plan.no_fit.is_empty());
        assert_eq!(plan.placed["qwen"], on_cpu("a", 900, 2));
        assert_eq!(plan.placed["kept"], on_cpu("c", 4, 1));
    }

    #[test]
    fn once_an_executor_reports_a_gpu_models_leave_the_cpus() {
        let before = BTreeMap::from([("qwen".to_string(), on_cpu("a", 4, 1))]);
        let (reported, hosts) = cluster(&[("a", &[], 1), ("g", &[70], 0)]);
        let plan = replan(
            &[model("qwen", 4)],
            &before,
            &reported,
            &hosts,
            NO_BUDGET,
            2,
        );
        assert_eq!(
            plan.instructions,
            [told("a", "qwen", 0, &[]), told("g", "qwen", 0, &["g"])]
        );
        assert_eq!(plan.placed["qwen"], held(&[("g", 4)], 4, 2));
    }

    #[test]
    fn a_model_too_large_for_the_gpus_is_not_put_on_a_cpu() {
        let (reported, hosts) = cluster(&[("a", &[], 0), ("g", &[10], 0)]);
        let plan = replan(
            &[model("glm", 120)],
            &BTreeMap::new(),
            &reported,
            &hosts,
            NO_BUDGET,
            1,
        );
        assert_eq!(plan.instructions, []);
        assert_eq!(
            plan.no_fit["glm"],
            NoFit {
                need: 120 * GIB,
                available: 10 * GIB
            }
        );
    }

    #[test]
    fn nothing_is_placed_or_short_of_room_before_an_executor_serves() {
        let (reported, _) = cluster(&[("a", &[70], 0)]);
        let plan = replan(
            &[model("glm", 120)],
            &BTreeMap::new(),
            &reported,
            &HashMap::new(),
            NO_BUDGET,
            1,
        );
        assert_eq!(plan, super::Plan::default());
    }

    #[test]
    fn a_scheduler_that_starts_adopts_what_the_executors_hold() {
        let (reported, hosts) = cluster(&[("a", &[10], 5), ("b", &[10], 5), ("c", &[], 3)]);
        let held = HashMap::from([
            (
                "a".to_string(),
                vec![
                    holding("glm", 0, &["a", "b"], 5),
                    holding("old", 0, &["a"], 2),
                ],
            ),
            ("b".to_string(), vec![holding("glm", 1, &["a", "b"], 5)]),
            // an older placement of glm that c has not taken off yet
            ("c".to_string(), vec![holding("glm", 0, &["c"], 3)]),
        ]);
        let needs = [model("glm", 121)];
        let adopted = adopt(&held, &reported, &needs);
        let glm = Placed {
            shares: vec![
                Share {
                    executor: "a".to_string(),
                    bytes: 121 * GIB / 2 + 121 * GIB % 2,
                },
                Share {
                    executor: "b".to_string(),
                    bytes: 121 * GIB / 2,
                },
            ],
            hosts: vec![host("a"), host("b")],
            bytes: 121 * GIB,
            sequence: 5,
            on_cpu: false,
        };
        assert_eq!(adopted["glm"], glm);
        assert_eq!(adopted["old"].bytes, 0, "no longer in the app");

        // the first plan keeps glm where it is, and takes off what is no longer in the app
        let plan = replan(&needs, &adopted, &reported, &hosts, NO_BUDGET, 6);
        assert_eq!(plan.placed, BTreeMap::from([("glm".to_string(), glm)]));
        assert_eq!(plan.instructions, [told("a", "old", 0, &[])]);
    }

    #[test]
    fn a_placement_with_a_rank_no_executor_reports_is_not_adopted() {
        let (reported, _) = cluster(&[("a", &[10], 5)]);
        let held = HashMap::from([("a".to_string(), vec![holding("glm", 0, &["a", "b"], 5)])]);
        assert!(adopt(&held, &reported, &[model("glm", 120)]).is_empty());
    }

    #[test]
    fn the_same_inputs_give_the_same_plan() {
        let needs = [model("small", 15), model("large", 120), model("mid", 30)];
        let (reported, hosts) = cluster(&[
            ("c", &[30], 0),
            ("a", &[70], 0),
            ("b", &[70], 0),
            ("d", &[40], 0),
        ]);
        let first = replan(&needs, &BTreeMap::new(), &reported, &hosts, NO_BUDGET, 1);
        for _ in 0..20 {
            let (reported, hosts) = cluster(&[
                ("d", &[40], 0),
                ("b", &[70], 0),
                ("a", &[70], 0),
                ("c", &[30], 0),
            ]);
            assert_eq!(
                replan(&needs, &BTreeMap::new(), &reported, &hosts, NO_BUDGET, 1),
                first
            );
        }
        assert_eq!(
            first
                .instructions
                .iter()
                .map(|i| (i.model.as_str(), i.executor.as_str(), i.rank))
                .collect::<Vec<_>>(),
            [
                ("large", "a", 0),
                ("large", "b", 1),
                ("mid", "c", 0),
                ("small", "d", 0)
            ],
            "large takes 60 of a and of b, mid fits c exactly, and only d still holds small"
        );
    }

    #[test]
    fn the_budget_leaves_room_on_each_gpu() {
        let (reported, hosts) = cluster(&[("a", &[40, 40], 0)]);
        let plan = replan(
            &[model("glm", 75)],
            &BTreeMap::new(),
            &reported,
            &hosts,
            |free| free.saturating_sub(4 * GIB),
            1,
        );
        assert_eq!(
            plan.no_fit["glm"],
            NoFit {
                need: 75 * GIB,
                available: 72 * GIB
            }
        );
    }
}
