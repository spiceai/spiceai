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

use std::{borrow::Cow, collections::HashMap, sync::Arc};

use spicepod::component::worker::Worker as WorkerComponent;
use tokio::sync::RwLock;

use crate::{Error, Result};

pub type WorkerRegistry = Arc<RwLock<HashMap<String, Arc<dyn Worker>>>>;

#[derive(Clone, Debug, PartialEq)]
pub enum WorkerScheduleParameters {
    Sql {
        cron: String,
        sql: String,
    },
    Prompt {
        cron: String,
        model: String,
        prompt: String,
    },
}

impl WorkerScheduleParameters {
    #[must_use]
    pub fn cron(&self) -> String {
        match self {
            WorkerScheduleParameters::Prompt { cron, .. }
            | WorkerScheduleParameters::Sql { cron, .. } => cron.clone(),
        }
    }
}

pub(crate) fn try_construct_worker(
    worker: &WorkerComponent,
    app: &app::App,
) -> Result<Arc<dyn Worker>> {
    worker
        .validate()
        .map_err(|message| Error::InvalidWorker { message })?;
    let schedule = if let Some(model) = &worker.model {
        if !app.models.iter().any(|entry| &entry.name == model) {
            return Err(Error::InvalidWorker {
                message: format!(
                    "Worker '{}' cannot find model '{}'. Set model to a name in models.",
                    worker.name.escape_debug(),
                    model.escape_debug()
                ),
            });
        }
        let prompt = worker
            .params
            .get("prompt")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::InvalidWorker {
                message: format!(
                    "Worker '{}' requires a string in params.prompt.",
                    worker.name.escape_debug()
                ),
            })?;
        worker
            .cron
            .as_ref()
            .map(|cron| WorkerScheduleParameters::Prompt {
                cron: cron.clone(),
                model: model.clone(),
                prompt: prompt.to_owned(),
            })
    } else {
        worker
            .cron
            .as_ref()
            .zip(worker.sql.as_ref())
            .map(|(cron, sql)| WorkerScheduleParameters::Sql {
                cron: cron.clone(),
                sql: sql.clone(),
            })
    };
    Ok(Arc::new(ScheduledWorker {
        name: worker.name.clone(),
        description: worker.description.clone(),
        schedule,
    }))
}

pub trait Worker: Send + Sync {
    fn name(&self) -> Cow<'_, str>;
    fn description(&self) -> Option<Cow<'_, str>>;
    fn schedule_parameters(&self) -> Option<&WorkerScheduleParameters>;
}

struct ScheduledWorker {
    name: String,
    description: Option<String>,
    schedule: Option<WorkerScheduleParameters>,
}

impl Worker for ScheduledWorker {
    fn name(&self) -> Cow<'_, str> {
        self.name.as_str().into()
    }
    fn description(&self) -> Option<Cow<'_, str>> {
        self.description.as_deref().map(Into::into)
    }
    fn schedule_parameters(&self) -> Option<&WorkerScheduleParameters> {
        self.schedule.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use spicepod::component::model::Model;

    #[test]
    fn scheduled_prompts_resolve_direct_models_and_routes_by_name() {
        let app = app::AppBuilder::new("jobs")
            .with_model(Model::new("openai:gpt-4o", "direct"))
            .with_model(
                serde_json::from_value(json!({"name":"chat","route":{"targets":["direct"]}}))
                    .expect("route"),
            )
            .build();
        for name in ["direct", "chat", "missing"] {
            let cfg = serde_json::from_value(json!({"name":"report","model":name,"cron":"0 0 8 * * *","params":{"prompt":"private-marker"}})).expect("worker");
            let result = try_construct_worker(&cfg, &app);
            if name == "missing" {
                let Err(error) = result else {
                    panic!("accepted a missing model")
                };
                let message = error.to_string();
                assert!(message.contains("missing") && !message.contains("private-marker"));
            } else {
                assert!(matches!(
                    result.expect("worker").schedule_parameters(),
                    Some(WorkerScheduleParameters::Prompt { model, prompt, .. })
                        if model == name && prompt == "private-marker"
                ));
            }
        }
    }
}
