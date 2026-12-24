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

//! A model that sends each request to one of the Spicepod's other models.

use std::collections::HashSet;
use std::time::Duration;

#[cfg(feature = "schemars")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::worker::RouterConfig;

/// How a route picks the target that gets a request.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RouteStrategy {
    /// The targets in list order. When one fails, the next one gets the request.
    #[default]
    Fallback,
    /// A target at random, in proportion to its `weight`. When it fails, the others get the
    /// request in weight order.
    Weighted,
    /// Each target in turn. When one fails, the next one in turn gets the request.
    RoundRobin,
    /// The target with the lowest recent time to first token, as a moving average. A target
    /// with no request for a while gets the next one, so the route sees a target that got
    /// faster. When the pick fails, the others get the request from fastest to slowest.
    LowestLatency,
}

impl RouteStrategy {
    /// The name a Spicepod gives the strategy.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fallback => "fallback",
            Self::Weighted => "weighted",
            Self::RoundRobin => "round_robin",
            Self::LowestLatency => "lowest_latency",
        }
    }
}

/// Makes a model a route over other models of the Spicepod. Clients call the route by its name,
/// like any model, and the route sends each request to one of its targets.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ModelRoute {
    /// How the route picks a target. Default: `fallback`.
    #[serde(default)]
    pub strategy: RouteStrategy,

    /// The longest each target may take to send its first token, such as `20s`. A target that
    /// takes longer is abandoned, and the request goes to the next target. Default: no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,

    /// The models the route sends requests to.
    #[cfg_attr(feature = "schemars", schemars(extend("minItems" = 1)))]
    pub targets: Vec<RouteTarget>,
}

/// One model a route sends requests to.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RouteTarget {
    /// The name of a model in the same Spicepod.
    #[cfg_attr(feature = "schemars", schemars(extend("pattern" = r"\S")))]
    pub model: String,

    /// The target's share of requests under the `weighted` strategy, relative to the weights of
    /// the other targets. A target with weight 0 gets a request only when the others fail.
    /// Default: 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u32>,
}

impl RouteTarget {
    /// The target's weight: 1 when the Spicepod sets none.
    #[must_use]
    pub fn weight(&self) -> u32 {
        self.weight.unwrap_or(1)
    }
}

impl ModelRoute {
    /// The longest each target may take to send its first token, if the route sets a limit.
    ///
    /// # Errors
    ///
    /// When `timeout` is not a duration greater than zero, such as `20s`.
    pub fn first_token_timeout(&self) -> Result<Option<Duration>, String> {
        let Some(timeout) = self.timeout.as_deref() else {
            return Ok(None);
        };
        match duration_parse::parse_duration(timeout) {
            Ok(duration) if !duration.is_zero() => Ok(Some(duration)),
            _ => Err(format!(
                "The route's timeout '{timeout}' is not a duration greater than zero. Set a duration such as 20s, or remove timeout."
            )),
        }
    }

    /// Each problem with this route, as a sentence that says what to change. `name` is the
    /// name of the model the route belongs to.
    #[must_use]
    pub fn problems(&self, name: &str) -> Vec<String> {
        let mut problems = Vec::new();
        if self.targets.is_empty() {
            problems.push(format!(
                "Route '{name}' has no targets. Add at least one model under route.targets."
            ));
        }
        let mut seen = HashSet::new();
        for target in &self.targets {
            let model = target.model.trim();
            if model.is_empty() {
                problems.push(format!(
                    "Route '{name}' has a target with no model. Set model to the name of a model in this Spicepod."
                ));
                continue;
            }
            if model == name {
                problems.push(format!(
                    "Route '{name}' lists itself as a target. Remove that target."
                ));
            }
            if !seen.insert(model) {
                problems.push(format!(
                    "Route '{name}' lists the model '{model}' more than once. Remove the duplicate target."
                ));
            }
            if target.weight.is_some() && self.strategy != RouteStrategy::Weighted {
                problems.push(format!(
                    "Route '{name}' sets a weight on '{model}', but only the weighted strategy uses weights. Remove the weight, or set strategy: weighted."
                ));
            }
        }
        if let Err(problem) = self.first_token_timeout() {
            problems.push(format!("Route '{name}': {problem}"));
        }
        problems
    }

    /// The `models` entry that defines the model `name` as this route, as Spicepod YAML.
    ///
    /// # Errors
    ///
    /// Returns an error if the YAML cannot be serialized or contains unescaped control characters.
    pub fn models_entry(&self, name: &str) -> yaml::Result<String> {
        #[derive(Serialize)]
        struct Entry<'a> {
            name: &'a str,
            route: &'a ModelRoute,
        }

        #[derive(Serialize)]
        struct Routes<'a> {
            models: [Entry<'a>; 1],
        }

        let entry = yaml::to_string(&Routes {
            models: [Entry { name, route: self }],
        })?;
        if entry.chars().any(|c| c != '\n' && c.is_control()) {
            return Err(serde::ser::Error::custom(
                "The model entry contains an unescaped control character.",
            ));
        }
        Ok(entry)
    }

    /// The route that a worker's `load_balance.routing` list describes: entries with `order` are
    /// fallback targets in ascending order, entries with `weight` are weighted targets, and
    /// entries with only `from` are round robin targets.
    #[must_use]
    pub fn from_load_balance(routing: &[RouterConfig]) -> Self {
        let strategy = match routing.first() {
            Some(RouterConfig::Weighted { .. }) => RouteStrategy::Weighted,
            Some(RouterConfig::RoundRobin { .. }) => RouteStrategy::RoundRobin,
            Some(RouterConfig::Fallback { .. }) | None => RouteStrategy::Fallback,
        };
        let mut ordered: Vec<(u32, RouteTarget)> = routing
            .iter()
            .map(|config| match config {
                RouterConfig::Fallback { from, order } => (
                    *order,
                    RouteTarget {
                        model: from.clone(),
                        weight: None,
                    },
                ),
                RouterConfig::Weighted { from, weight } => (
                    0,
                    RouteTarget {
                        model: from.clone(),
                        weight: Some(*weight),
                    },
                ),
                RouterConfig::RoundRobin { from } => (
                    0,
                    RouteTarget {
                        model: from.clone(),
                        weight: None,
                    },
                ),
            })
            .collect();
        // A stable sort, so fallback targets with the same order keep their list order.
        ordered.sort_by_key(|(order, _)| *order);
        Self {
            strategy,
            timeout: None,
            targets: ordered.into_iter().map(|(_, target)| target).collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(yaml: &str) -> ModelRoute {
        yaml::from_str(yaml).expect("a valid route")
    }

    #[test]
    fn a_route_defaults_to_fallback_with_no_timeout() {
        let route = route("targets:\n  - model: local\n  - model: hosted\n");
        assert_eq!(route.strategy, RouteStrategy::Fallback);
        assert_eq!(route.first_token_timeout(), Ok(None));
        assert_eq!(
            route
                .targets
                .iter()
                .map(|t| (t.model.as_str(), t.weight()))
                .collect::<Vec<_>>(),
            vec![("local", 1), ("hosted", 1)]
        );
        assert_eq!(route.problems("chat"), Vec::<String>::new());
    }

    #[test]
    fn strategies_are_named_in_snake_case() {
        for (name, strategy) in [
            ("fallback", RouteStrategy::Fallback),
            ("weighted", RouteStrategy::Weighted),
            ("round_robin", RouteStrategy::RoundRobin),
            ("lowest_latency", RouteStrategy::LowestLatency),
        ] {
            let parsed = route(&format!("strategy: {name}\ntargets:\n  - model: a\n"));
            assert_eq!(parsed.strategy, strategy);
            assert_eq!(strategy.as_str(), name);
        }
        yaml::from_str::<ModelRoute>("strategy: round-robin\ntargets: []\n")
            .expect_err("round-robin is not a strategy");
    }

    #[test]
    fn a_timeout_is_a_duration_greater_than_zero() {
        let parsed = route("timeout: 20s\ntargets:\n  - model: a\n");
        assert_eq!(
            parsed.first_token_timeout(),
            Ok(Some(Duration::from_secs(20)))
        );
        for timeout in ["0s", "soon"] {
            let parsed = route(&format!("timeout: {timeout}\ntargets:\n  - model: a\n"));
            assert!(parsed.first_token_timeout().is_err(), "{timeout}");
            assert_eq!(parsed.problems("chat").len(), 1, "{timeout}");
        }
    }

    #[test]
    fn unknown_keys_are_refused() {
        yaml::from_str::<ModelRoute>("targets:\n  - model: a\n    order: 1\n")
            .expect_err("order is not a key of a target");
        yaml::from_str::<ModelRoute>("targets: []\nretries: 2\n")
            .expect_err("retries is not a key of a route");
    }

    #[test]
    fn each_problem_names_the_route_and_what_to_change() {
        let parsed = route(
            "targets:\n  - model: chat\n  - model: a\n  - model: a\n    weight: 2\n  - model: ' '\n",
        );
        let problems = parsed.problems("chat");
        assert_eq!(problems.len(), 4, "{problems:#?}");
        assert!(problems[0].contains("lists itself"));
        assert!(problems[1].contains("more than once"));
        assert!(problems[2].contains("only the weighted strategy uses weights"));
        assert!(problems[3].contains("no model"));
        assert!(problems.iter().all(|p| p.starts_with("Route 'chat'")));
        assert_eq!(route("targets: []\n").problems("chat").len(), 1);
    }

    #[test]
    fn a_weight_of_zero_is_a_target_only_for_fallback() {
        let parsed = route(
            "strategy: weighted\ntargets:\n  - model: a\n    weight: 3\n  - model: b\n    weight: 0\n",
        );
        assert_eq!(parsed.problems("chat"), Vec::<String>::new());
        assert_eq!(parsed.targets[1].weight(), 0);
    }

    #[test]
    fn the_models_entry_reads_back_as_the_same_route() {
        let original = route(
            "strategy: weighted\ntimeout: 20s\ntargets:\n  - model: a\n    weight: 3\n  - model: b\n",
        );
        let entry = original.models_entry("chat").expect("valid entry");
        assert!(
            entry.starts_with("models:\n  - name: chat\n    route:\n"),
            "{entry}"
        );
        let mut parsed: serde_json::Value = yaml::from_str(&entry).expect("valid YAML");
        parsed["models"][0]["description"] = serde_json::json!("A route");
        let reread: crate::component::model::Model =
            serde_json::from_value(parsed["models"][0].clone()).expect("a model");
        assert_eq!(reread.description.as_deref(), Some("A route"));
        assert_eq!(reread.route, Some(original), "{entry}");
    }

    #[test]
    fn a_models_entry_preserves_names_that_yaml_would_parse_as_other_values() {
        let mut original = route("targets: [{ model: hosted }]");
        for name in [
            "",
            "true",
            "42",
            "null",
            "~",
            "1.5",
            "- x",
            " chat ",
            "west: chat",
            "chat #1",
            "a\nb",
        ] {
            original.targets[0].model = name.to_string();
            let entry = original.models_entry(name).expect("valid entry");
            let parsed: serde_json::Value = yaml::from_str(&entry).expect("valid YAML");
            let model = &parsed["models"][0];
            assert_eq!(model["name"], name, "{entry}");
            assert_eq!(model["route"]["targets"][0]["model"], name, "{entry}");
            assert_eq!(entry.lines().count(), 6, "{entry}");
        }
    }

    #[test]
    fn a_models_entry_never_emits_raw_terminal_controls() {
        let mut original = route("targets: [{ model: hosted }]");
        let check = |result: yaml::Result<String>| match result {
            Ok(entry) => assert!(!entry.contains('\x1b')),
            Err(error) => assert!(error.to_string().contains("unescaped control character")),
        };
        check(original.models_entry("a\x1bb"));
        original.targets[0].model = "a\x1bb".to_string();
        check(original.models_entry("chat"));
    }

    #[test]
    fn a_load_balance_list_becomes_the_same_route() {
        let fallback = ModelRoute::from_load_balance(&[
            RouterConfig::Fallback {
                from: "hosted".to_string(),
                order: 2,
            },
            RouterConfig::Fallback {
                from: "local".to_string(),
                order: 1,
            },
            RouterConfig::Fallback {
                from: "backup".to_string(),
                order: 2,
            },
        ]);
        assert_eq!(fallback.strategy, RouteStrategy::Fallback);
        assert_eq!(
            fallback
                .targets
                .iter()
                .map(|t| t.model.as_str())
                .collect::<Vec<_>>(),
            vec!["local", "hosted", "backup"]
        );
        assert_eq!(fallback.problems("chat"), Vec::<String>::new());

        let weighted = ModelRoute::from_load_balance(&[
            RouterConfig::Weighted {
                from: "a".to_string(),
                weight: 3,
            },
            RouterConfig::Weighted {
                from: "b".to_string(),
                weight: 1,
            },
        ]);
        assert_eq!(weighted.strategy, RouteStrategy::Weighted);
        assert_eq!(
            weighted
                .targets
                .iter()
                .map(|t| (t.model.as_str(), t.weight()))
                .collect::<Vec<_>>(),
            vec![("a", 3), ("b", 1)]
        );

        let round_robin = ModelRoute::from_load_balance(&[
            RouterConfig::RoundRobin {
                from: "a".to_string(),
            },
            RouterConfig::RoundRobin {
                from: "b".to_string(),
            },
        ]);
        assert_eq!(round_robin.strategy, RouteStrategy::RoundRobin);
        assert_eq!(round_robin.problems("chat"), Vec::<String>::new());
    }
}
