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

use async_trait::async_trait;
use secrecy::SecretString;
use spicepod::component::tool::Tool;
use std::{collections::HashMap, sync::Arc};

use crate::catalog::SpiceToolCatalog;
use crate::factory::IndividualToolFactory;
use app::App;
use runtime_query_engine::query_engine::QueryEngine;
use tokio::sync::RwLock;
use tools::SpiceModelTool;

use super::load::LoadMemoryTool;
use super::store::StoreMemoryTool;

pub struct MemoryToolCatalog {
    df: Arc<dyn QueryEngine>,
    app: Arc<RwLock<Option<Arc<App>>>>,
}

impl MemoryToolCatalog {
    #[must_use]
    pub fn new(df: Arc<dyn QueryEngine>, app: Arc<RwLock<Option<Arc<App>>>>) -> Self {
        Self { df, app }
    }

    #[must_use]
    pub fn name() -> &'static str {
        "memory"
    }

    fn get_tool(
        &self,
        id: &str,
        name: Option<&str>,
        description: Option<&str>,
    ) -> Option<Arc<dyn SpiceModelTool>> {
        let name = name.unwrap_or(id);
        match id {
            "load" => Some(Arc::new(LoadMemoryTool::new(
                Arc::clone(&self.df),
                Arc::clone(&self.app),
                Some(name),
                description,
            ))),
            "store" => Some(Arc::new(StoreMemoryTool::new(
                Arc::clone(&self.df),
                Arc::clone(&self.app),
                Some(name),
                description,
            ))),
            _ => None,
        }
    }
}

/// Memory tools need a `memory:` dataset to read from and write to.
fn has_memory_dataset(app: Option<&App>) -> bool {
    app.is_some_and(|app| !app.datasets_of_connector_type("memory").is_empty())
}

impl IndividualToolFactory for MemoryToolCatalog {
    fn construct(
        &self,
        component: &Tool,
        _params_with_secrets: HashMap<String, SecretString>,
    ) -> Result<Arc<dyn SpiceModelTool>, Box<dyn std::error::Error + Send + Sync>> {
        let Some(("memory", id)) = component.from.split_once(':') else {
            return Err(format!(
                "Invalid component `from` field. Expected: `memory:<tool_id>`. Error: {}",
                component.from
            )
            .into());
        };

        self.get_tool(
            id,
            Some(component.name.as_str()),
            component.description.as_deref(),
        )
        .ok_or_else(|| format!("Tool with id `{id}` not found in memory tool catalog").into())
    }
}

#[async_trait]
impl SpiceToolCatalog for MemoryToolCatalog {
    fn name(&self) -> &str {
        Self::name()
    }
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn all(&self) -> Vec<Arc<dyn SpiceModelTool>> {
        if !has_memory_dataset(self.app.read().await.as_deref()) {
            return Vec::new();
        }
        vec![
            Arc::new(LoadMemoryTool::new(
                Arc::clone(&self.df),
                Arc::clone(&self.app),
                None,
                None,
            )),
            Arc::new(StoreMemoryTool::new(
                Arc::clone(&self.df),
                Arc::clone(&self.app),
                None,
                None,
            )),
        ]
    }

    async fn get(&self, name: &str) -> Option<Arc<dyn SpiceModelTool>> {
        if !has_memory_dataset(self.app.read().await.as_deref()) {
            return None;
        }
        self.get_tool(name, None, None)
    }

    fn try_get(&self, name: &str) -> Option<Arc<dyn SpiceModelTool>> {
        // A contended lock resolves the tool rather than hiding it, as in `try_all`.
        if self
            .app
            .try_read()
            .is_ok_and(|app| !has_memory_dataset(app.as_deref()))
        {
            return None;
        }
        self.get_tool(name, None, None)
    }

    fn try_all(&self) -> Vec<Arc<dyn SpiceModelTool>> {
        // A contended lock lists the tools rather than hiding them.
        if self
            .app
            .try_read()
            .is_ok_and(|app| !has_memory_dataset(app.as_deref()))
        {
            return Vec::new();
        }
        ["load", "store"]
            .iter()
            .filter_map(|id| self.get_tool(id, None, None))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use app::AppBuilder;
    use runtime_query_engine::session::QuerySession;
    use spicepod::component::dataset::Dataset;

    fn catalog(app: App) -> MemoryToolCatalog {
        MemoryToolCatalog::new(
            Arc::new(QuerySession::new(Arc::new(
                util::session_state::session_context(),
            ))),
            Arc::new(RwLock::new(Some(Arc::new(app)))),
        )
    }

    /// `memory__load` / `memory__store` must not resolve when no `memory:` dataset exists,
    /// matching `all` / `try_all`, which do not list them.
    #[tokio::test]
    async fn memory_tools_do_not_resolve_without_memory_dataset() {
        let catalog = catalog(AppBuilder::new("no_memory").build());

        assert!(catalog.all().await.is_empty());
        assert!(catalog.try_all().is_empty());
        for name in ["load", "store"] {
            assert!(catalog.get(name).await.is_none(), "get({name})");
            assert!(catalog.try_get(name).is_none(), "try_get({name})");
        }
    }

    #[tokio::test]
    async fn memory_tools_resolve_with_memory_dataset() {
        let catalog = catalog(
            AppBuilder::new("with_memory")
                .with_dataset(Dataset::new("memory:store", "llm_memory"))
                .build(),
        );

        assert_eq!(catalog.all().await.len(), 2);
        assert_eq!(catalog.try_all().len(), 2);
        for name in ["load", "store"] {
            assert!(catalog.get(name).await.is_some(), "get({name})");
            assert!(catalog.try_get(name).is_some(), "try_get({name})");
        }
        assert!(catalog.get("unknown").await.is_none());
    }
}
