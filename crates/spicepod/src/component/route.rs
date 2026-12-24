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
#[serde(from = "TargetSpec", into = "TargetSpec")]
#[cfg_attr(feature = "schemars", schemars(with = "TargetSpec"))]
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

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(
    untagged,
    deny_unknown_fields,
    expecting = "a model name or a target with model and optional weight"
)]
enum TargetSpec {
    Name(#[cfg_attr(feature = "schemars", schemars(extend("pattern" = r"\S")))] String),
    Weighted {
        #[cfg_attr(feature = "schemars", schemars(extend("pattern" = r"\S")))]
        model: String,
        weight: Option<u32>,
    },
}

impl From<TargetSpec> for RouteTarget {
    fn from(value: TargetSpec) -> Self {
        match value {
            TargetSpec::Name(model) => Self {
                model,
                weight: None,
            },
            TargetSpec::Weighted { model, weight } => Self { model, weight },
        }
    }
}

impl From<RouteTarget> for TargetSpec {
    fn from(value: RouteTarget) -> Self {
        match value.weight {
            None => Self::Name(value.model),
            weight => Self::Weighted {
                model: value.model,
                weight,
            },
        }
    }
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
    fn named_targets_round_trip_as_strings_and_preserve_weights() {
        let parsed = route("targets: [local, hosted]");
        assert_eq!(parsed.strategy, RouteStrategy::Fallback);
        assert_eq!(parsed.targets[0].model, "local");
        assert_eq!(
            serde_json::to_value(&parsed).expect("serialize")["targets"],
            serde_json::json!(["local", "hosted"])
        );
        let weighted = route("strategy: weighted\ntargets: [{model: a, weight: 3}, b]");
        assert_eq!(weighted.targets[1].weight(), 1);
        assert_eq!(
            route(&yaml::to_string(&weighted).expect("serialize")),
            weighted
        );
        let error = yaml::from_str::<ModelRoute>("targets: [{model: a, order: 1}]")
            .expect_err("order is not a target field");
        assert!(
            error.to_string().contains("model and optional weight"),
            "{error}"
        );
    }
}
