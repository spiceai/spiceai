/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use std::collections::HashMap;

use super::{Nameable, WithDependsOn};
#[cfg(feature = "schemars")]
use schemars::JsonSchema;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, PartialEq)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub name: String,

    pub description: Option<String>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub params: HashMap<String, Value>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerInput {
    name: String,
    description: Option<String>,
    #[serde(default)]
    params: HashMap<String, Value>,
    model: Option<String>,
    sql: Option<String>,
    cron: Option<String>,
    #[serde(default, rename = "load_balance", deserialize_with = "retired_routing")]
    _legacy: (),
}

fn retired_routing<'de, D: Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(de::Error::custom(
        "Workers no longer support load_balance. Define a named route under models. For plain from entries, set strategy to round_robin. Keep cron and params.prompt and set model to the route name. See https://spiceai.org/docs/features/large-language-models/model-routing#migrate-a-worker",
    ))
}

impl<'de> Deserialize<'de> for Worker {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let input = WorkerInput::deserialize(deserializer)?;
        let worker = Self {
            name: input.name,
            description: input.description,
            params: input.params,
            model: input.model,
            sql: input.sql,
            cron: input.cron,
        };
        worker.validate().map_err(de::Error::custom)?;
        Ok(worker)
    }
}

impl Worker {
    /// # Errors
    ///
    /// Returns the missing or conflicting fields of this worker.
    pub fn validate(&self) -> Result<(), String> {
        let name = self.name.escape_debug();
        if self.model.is_some() == self.sql.is_some() {
            return Err(format!(
                "Worker '{name}' requires exactly one of model or sql."
            ));
        }
        if let Some(model) = &self.model {
            if model.trim().is_empty() {
                return Err(format!(
                    "Worker '{name}' requires a model name. Set model to a chat model or route."
                ));
            }
            if self
                .cron
                .as_ref()
                .is_none_or(|value| value.trim().is_empty())
            {
                return Err(format!("Worker '{name}' requires a schedule. Set cron."));
            }
            if self
                .params
                .get("prompt")
                .and_then(Value::as_str)
                .is_none_or(|value| value.trim().is_empty())
            {
                return Err(format!(
                    "Worker '{name}' requires a prompt. Set params.prompt to a nonempty string."
                ));
            }
        }
        Ok(())
    }
}

impl Nameable for Worker {
    fn name(&self) -> &str {
        &self.name
    }
}

impl WithDependsOn<Worker> for Worker {
    fn depends_on(&self, _depends_on: &[String]) -> Worker {
        Worker {
            name: self.name.clone(),
            description: self.description.clone(),
            params: self.params.clone(),
            model: self.model.clone(),
            cron: self.cron.clone(),
            sql: self.sql.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Worker;
    use serde_json::json;

    #[test]
    fn a_worker_schedules_a_named_model_or_sql() {
        for job in [
            json!({"name":"daily","cron":"0 8 * * *","model":"chat","params":{"prompt":"Summarize sales."}}),
            json!({"name":"report","cron":"0 8 * * *","sql":"SELECT 1"}),
        ] {
            let worker: Worker = serde_json::from_value(job).expect("scheduled worker");
            let encoded = yaml::to_string(&worker).expect("worker YAML");
            assert!(!encoded.contains("load_balance"));
            assert_eq!(
                yaml::from_str::<Worker>(&encoded).expect("round trip"),
                worker
            );
        }
    }

    #[test]
    fn invalid_schedules_name_the_field_without_exposing_prompts() {
        for (job, problem) in [
            (json!({}), "exactly one"),
            (json!({"model":"   "}), "model name"),
            (
                json!({"model":"chat","cron":"  ","params":{"prompt":"private-marker"}}),
                "cron",
            ),
            (
                json!({"model":"chat","cron":"0 * * * *","params":{"prompt":" "}}),
                "params.prompt",
            ),
            (
                json!({"load_balance":{"routing":[{"from":"local"}]}}),
                "named route",
            ),
            (json!({"load_balance":null}), "load_balance"),
            (json!({"model":"chat","sql":"SELECT 1"}), "exactly one"),
            (
                json!({"model":"chat","params":{"prompt":"private-marker"}}),
                "cron",
            ),
            (json!({"model":"chat","cron":"* * * * *"}), "params.prompt"),
            (
                json!({"model":"chat","cron":"* * * * *","params":{"prompt":["private-marker"]}}),
                "params.prompt",
            ),
        ] {
            let mut job = job;
            job["name"] = json!("report");
            let err = serde_json::from_value::<Worker>(job)
                .expect_err("invalid job")
                .to_string();
            assert!(
                err.contains(problem) && !err.contains("private-marker"),
                "{err}"
            );
        }
    }
}
