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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_openai::types::chat::{
    ChatCompletionRequestUserMessageArgs, CreateChatCompletionRequestArgs,
};
use scheduler::Result;
use scheduler::task::ScheduledTask;
use tonic::async_trait;
use tracing_futures::Instrument;

use runtime_auth::{AuthPrincipalRef, AuthRequestContext, SystemPrincipal};
use runtime_request_context::{Protocol, RequestContext};

use crate::{
    Runtime,
    worker::{Worker, WorkerScheduleParameters},
};

pub struct WorkerPromptTask {
    runtime: Arc<Runtime>,
    worker: Arc<dyn Worker>,
}

impl WorkerPromptTask {
    pub fn new(runtime: Arc<Runtime>, worker: Arc<dyn Worker>) -> Self {
        Self { runtime, worker }
    }
}

#[async_trait]
impl ScheduledTask for WorkerPromptTask {
    async fn execute(&self) -> Result<()> {
        let runtime = &self.runtime;
        let worker_name = self.worker.name();
        let Some(WorkerScheduleParameters::Prompt {
            model: model_name,
            prompt,
            ..
        }) = self.worker.schedule_parameters()
        else {
            return Ok(());
        };
        if !is_current(runtime, &self.worker).await {
            return Ok(());
        }
        let input = if runtime.zero_data_retention().is_enabled() {
            "[redacted]"
        } else {
            prompt.as_str()
        };
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "scheduled_worker", input = %input, worker = %worker_name, model = %model_name);
        async {
            let failure = |detail: &str| {
                let message = format!(
                    "Worker '{}' failed to run a prompt on '{}'. {detail}",
                    worker_name.escape_debug(),
                    model_name.escape_debug()
                );
                tracing::error!(target: "task_history", "{message}");
                scheduler::Error::RefreshTaskFailure {
                    source: message.into(),
                }
            };
            let model = runtime
                .completion_llms()
                .read()
                .await
                .get(model_name)
                .cloned()
                .ok_or_else(|| failure("The chat model is unavailable. Check the model status."))?;
            let message_args = ChatCompletionRequestUserMessageArgs::default()
                .content(prompt.clone())
                .build()
                .map_err(|_| failure("Check params.prompt."))?;
            let chat_request = CreateChatCompletionRequestArgs::default()
                .model(model_name.as_str())
                .messages(vec![message_args.into()])
                .build()
                .map_err(|_| failure("Check the model name and prompt."))?;

            // The prompt is the operator's, configured in the Spicepod, so it runs as the
            // runtime acting for the operator: with write access, so its model may call the
            // read-write tools (an MCP server's, `store_memory`) the operator gave it. With no
            // principal it could only read.
            let outcome: std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> =
                async {
                    let context = Arc::new(RequestContext::builder(Protocol::Internal).build());
                    let principal: AuthPrincipalRef = Arc::new(SystemPrincipal);
                    context.set_auth_principal(principal)?;
                    context.scope(model.chat_request(chat_request)).await?;
                    Ok(())
                }
                .await;
            outcome.map_err(|error| {
                if runtime.zero_data_retention().is_enabled() {
                    failure("Check the model status and tool permissions.")
                } else {
                    failure(&error.to_string())
                }
            })
        }
        .instrument(span)
        .await
    }
}

async fn is_current(runtime: &Runtime, worker: &Arc<dyn Worker>) -> bool {
    runtime
        .workers
        .read()
        .await
        .get(worker.name().as_ref())
        .is_some_and(|current| Arc::ptr_eq(current, worker))
}

pub struct WorkerSqlTask {
    runtime: Arc<Runtime>,
    worker: Arc<dyn Worker>,
    /// Whether the run before this one was skipped, so a run of skips warns once.
    skipped: AtomicBool,
}

impl WorkerSqlTask {
    pub fn new(runtime: Arc<Runtime>, worker: Arc<dyn Worker>) -> Self {
        Self {
            runtime,
            worker,
            skipped: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl ScheduledTask for WorkerSqlTask {
    async fn execute(&self) -> Result<()> {
        let runtime = &self.runtime;
        let worker_name = self.worker.name();
        let Some(WorkerScheduleParameters::Sql { sql, .. }) = self.worker.schedule_parameters()
        else {
            return Ok(());
        };
        if !is_current(runtime, &self.worker).await {
            return Ok(());
        }
        let input = if runtime.zero_data_retention().is_enabled() {
            "[redacted]"
        } else {
            sql.as_str()
        };
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "scheduled_worker", input = %input, worker = %worker_name);

        async {
            if !runtime.status.is_ready_for_scheduled_work() {
                if self.skipped.swap(true, Ordering::Relaxed) {
                    tracing::debug!("Worker '{worker_name}' skipped a scheduled run: the runtime is not ready.");
                } else {
                    tracing::warn!("Worker '{worker_name}' skipped a scheduled run: the runtime is not ready. It runs at the first scheduled time after the runtime is ready.");
                }
                return Ok(());
            }
            self.skipped.store(false, Ordering::Relaxed);

            let df = runtime.datafusion();
            if let Err(e) = run_sql(df, sql).await {
                if runtime.zero_data_retention().is_enabled() {
                    tracing::error!(target: "task_history", "SQL worker '{worker_name}' failed. Check the query and dataset status.");
                } else {
                    tracing::error!(target: "task_history", "SQL worker '{worker_name}' failed: {e}");
                }
            }

            Ok(())
        }
        .instrument(span)
        .await
    }
}

/// Runs `sql` to completion, reading every result batch.
async fn run_sql(
    df: Arc<crate::datafusion::DataFusion>,
    sql: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let query_res = crate::datafusion::query::QueryBuilder::new(sql, df)
        .read_only(false)
        .build()
        .run()
        .await?;
    query_res.collect_batches().await?;
    Ok(())
}
