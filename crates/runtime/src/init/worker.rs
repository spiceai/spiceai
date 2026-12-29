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

use crate::{Runtime, status, worker::try_construct_worker};
use opentelemetry::KeyValue;
use runtime_metrics as metrics;
use telemetry::timing::TimeMeasurement;

impl Runtime {
    #[cfg(feature = "models")]
    pub async fn load_workers(self: Arc<Self>) {
        if let Some(app) = self.read_app().await {
            for worker in &app.workers {
                let runtime = Arc::clone(&self);
                runtime
                    .status
                    .update_worker(&worker.name, status::ComponentStatus::Initializing);
                runtime.load_worker(worker, &app).await;
            }
        }
    }

    async fn load_worker(
        self: Arc<Self>,
        cfg: &spicepod::component::worker::Worker,
        app: &app::App,
    ) {
        let _guard = TimeMeasurement::new(
            &metrics::workers::LOAD_DURATION_MS,
            &[KeyValue::new("worker", cfg.name.clone())],
        );

        tracing::info!("Loading worker [{}]...", cfg.name);

        let worker = match try_construct_worker(cfg, app) {
            Ok(worker) => worker,
            Err(e) => {
                tracing::error!("Failed to load worker [{}]: {e}", cfg.name);
                self.status.update_worker(
                    &cfg.name,
                    status::ComponentStatus::error_with_message(e.to_string()),
                );
                return;
            }
        };

        self.workers
            .write()
            .await
            .insert(cfg.name.clone(), Arc::clone(&worker));
        if let Err(e) = Arc::clone(&self).create_worker_schedule(worker).await {
            self.workers.write().await.remove(&cfg.name);
            tracing::error!("Failed to create scheduler for worker [{}]: {e}", cfg.name);
            self.status.update_worker(
                &cfg.name,
                status::ComponentStatus::error_with_message(e.to_string()),
            );
            return;
        }
        tracing::info!("Worker [{}] loaded, ready for use", cfg.name);
        metrics::workers::COUNT.add(1, &[KeyValue::new("worker", cfg.name.clone())]);
        self.status
            .update_worker(&cfg.name, status::ComponentStatus::Ready);
    }

    async fn remove_worker(self: Arc<Self>, cfg: &spicepod::component::worker::Worker) -> bool {
        if self.workers.write().await.remove(&cfg.name).is_some() {
            metrics::workers::COUNT.add(-1, &[KeyValue::new("worker", cfg.name.clone())]);
        }
        if let Err(e) = Arc::clone(&self)
            .remove_worker_schedule(cfg.name.clone().into())
            .await
        {
            tracing::error!("Failed to remove scheduler for worker [{}]: {e}", cfg.name);
            self.status.update_worker(
                &cfg.name,
                status::ComponentStatus::error_with_message(e.to_string()),
            );
            return false;
        }
        tracing::info!("Worker [{}] has been unloaded", cfg.name);
        true
    }

    async fn update_worker(
        self: Arc<Self>,
        worker_config: &spicepod::component::worker::Worker,
        app: &app::App,
    ) {
        self.status
            .update_worker(&worker_config.name, status::ComponentStatus::Refreshing);
        if Arc::clone(&self).remove_worker(worker_config).await {
            Arc::clone(&self).load_worker(worker_config, app).await;
        }
    }

    pub(crate) async fn apply_worker_diff(
        self: Arc<Self>,
        current_app: &Arc<app::App>,
        new_app: &Arc<app::App>,
    ) {
        // Remove workers that are no longer in the app
        for worker in &current_app.workers {
            if !new_app.workers.iter().any(|w| w.name == worker.name) {
                let runtime = Arc::clone(&self);
                runtime
                    .status
                    .update_worker(&worker.name, status::ComponentStatus::Disabled);
                runtime.remove_worker(worker).await;
            }
        }

        for worker in &new_app.workers {
            if let Some(current_worker) = current_app.workers.iter().find(|w| w.name == worker.name)
            {
                let target_changed = worker.model.as_ref().is_some_and(|name| {
                    current_app.models.iter().any(|m| &m.name == name)
                        != new_app.models.iter().any(|m| &m.name == name)
                });
                if current_worker != worker
                    || target_changed
                    || !self.workers.read().await.contains_key(&worker.name)
                {
                    Arc::clone(&self).update_worker(worker, new_app).await;
                }
            } else {
                let runtime = Arc::clone(&self);
                runtime
                    .status
                    .update_worker(&worker.name, status::ComponentStatus::Initializing);
                runtime.load_worker(worker, new_app).await;
            }
        }
    }
}
