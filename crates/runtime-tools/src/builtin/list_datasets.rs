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
use app::App;
use async_trait::async_trait;
use datafusion::common::TableReference;
use itertools::Itertools;
use spicepod::component::dataset::Dataset;
use tools::SpiceModelTool;

pub const SPICE_DEFAULT_CATALOG: &str = "spice";
pub const SPICE_DEFAULT_SCHEMA: &str = "public";
use runtime_query_engine::allowlist::ResolvedTableAwareAllowlist;
use runtime_query_engine::query_engine::QueryEngine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use snafu::ResultExt;
use std::{borrow::Cow, collections::HashMap, sync::Arc};
use tokio::sync::RwLock;
use tracing_futures::Instrument;

pub struct ListDatasetsTool {
    name: String,
    description: String,
    table_allowlist: Option<ResolvedTableAwareAllowlist>,
    df: Arc<dyn QueryEngine>,
    app: Arc<RwLock<Option<Arc<App>>>>,
}

impl ListDatasetsTool {
    #[must_use]
    pub fn new(
        name: Option<&str>,
        description: Option<&str>,
        table_allowlist: Option<ResolvedTableAwareAllowlist>,
        df: Arc<dyn QueryEngine>,
        app: Arc<RwLock<Option<Arc<App>>>>,
    ) -> Self {
        Self {
            df,
            app,
            name: name.unwrap_or("list_datasets").to_string(),
            description: description
                .unwrap_or("List every dataset, view, and catalog visible to this runtime, with each entry's fully-qualified table name, description, columns, and capability flags (e.g. `can_search_documents`). Call this first whenever you need to discover what data is available before issuing `sql`, `search`, `table_schema`, or sample tools. Takes no arguments. Returns a JSON array; use the `table` field as the identifier for follow-up tool calls.")
                .to_string(),
            table_allowlist,
        }
    }
}

#[async_trait]
impl SpiceModelTool for ListDatasetsTool {
    fn name(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.name)
    }

    fn description(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(&self.description))
    }

    fn parameters(&self) -> Option<Value> {
        None
    }

    async fn call(&self, arg: &str) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let span = tracing::span!(target: "task_history", tracing::Level::INFO, "tool_use::list_datasets", tool = self.name().to_string(), input = arg);

        let result: Result<Vec<Value>, Box<dyn std::error::Error + Send + Sync>> = async {
            let elements =
                get_dataset_elements(Arc::clone(&self.df), Arc::clone(&self.app), self.table_allowlist.as_ref())
                    .await
                    .iter()
                    .map(serde_json::value::to_value)
                    .collect::<Result<Vec<Value>, _>>()
                    .boxed()?;

            let captured_output_json = serde_json::to_string(&elements).boxed()?;
            tracing::info!(target: "task_history", parent: &span, captured_output = %captured_output_json);
            Ok(elements)
        }.instrument(span.clone()).await;

        match result {
            Ok(value) => {
                let captured_output_json = serde_json::to_string(&value).boxed()?;
                tracing::info!(target: "task_history", parent: &span, captured_output = %captured_output_json);
                Ok(Value::Array(value))
            }
            Err(e) => {
                tracing::error!(target: "task_history", parent: &span, "{e}");
                Err(e)
            }
        }
    }
}

/// Return all datasets available in the runtime, with the properties visible to LLMs.
pub async fn get_dataset_elements(
    df: Arc<dyn QueryEngine>,
    app: Arc<RwLock<Option<Arc<App>>>>,
    opt_include: Option<&ResolvedTableAwareAllowlist>,
) -> Vec<ListDatasetElement> {
    let mut tables = get_table_elements(Arc::clone(&app), opt_include).await;
    let views = get_view_elements(Arc::clone(&app), opt_include).await;
    let catalogs = get_catalog_elements(df, Arc::clone(&app), opt_include).await;
    tables.extend(views);
    tables.extend(catalogs);

    tables
}

pub async fn get_table_elements(
    app: Arc<RwLock<Option<Arc<App>>>>,
    opt_include: Option<&ResolvedTableAwareAllowlist>,
) -> Vec<ListDatasetElement> {
    let Some(app) = app.read().await.clone() else {
        return vec![];
    };

    app.datasets
        .iter()
        .filter(|&d| {
            opt_include.is_none_or(|ts| ts.table_is_allowed(&TableReference::parse_str(&d.name)))
        })
        .map(|d| ListDatasetElement {
            table: TableReference::parse_str(&d.name)
                .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                .to_string(),
            can_search_documents: is_searchable(d),
            description: d.description.clone(),
            metadata: d.metadata.clone(),
        })
        .collect_vec()
}

/// A dataset is searchable when `search` can query it: it has embeddings or at
/// least one column with full-text search enabled.
fn is_searchable(d: &Dataset) -> bool {
    d.has_embeddings()
        || d.columns
            .iter()
            .any(|c| c.full_text_search.as_ref().is_some_and(|cfg| cfg.enabled))
}

pub async fn get_catalog_elements(
    df: Arc<dyn QueryEngine>,
    app: Arc<RwLock<Option<Arc<App>>>>,
    opt_include: Option<&ResolvedTableAwareAllowlist>,
) -> Vec<ListDatasetElement> {
    let Some(ref app) = *app.read().await else {
        return vec![];
    };

    app.catalogs
        .iter()
        .flat_map(|c| {
            let Some(ctlg) = df.session_context().catalog(c.name.as_str()) else {
                return vec![];
            };
            ctlg.schema_names()
                .iter()
                .flat_map(|s| {
                    let Some(schm) = ctlg.schema(s.as_str()) else {
                        return vec![];
                    };
                    schm.table_names()
                        .iter()
                        .map(|t| TableReference::Full {
                            table: t.as_str().into(),
                            schema: s.as_str().into(),
                            catalog: c.name.as_str().into(),
                        })
                        .filter(|d| opt_include.is_none_or(|ts| ts.table_is_allowed(d)))
                        .map(|table| ListDatasetElement {
                            table: table.to_string(),
                            can_search_documents: false,
                            description: None,
                            metadata: HashMap::new(),
                        })
                        .collect()
                })
                .collect()
        })
        .collect()
}

pub async fn get_view_elements(
    app: Arc<RwLock<Option<Arc<App>>>>,
    opt_include: Option<&ResolvedTableAwareAllowlist>,
) -> Vec<ListDatasetElement> {
    let Some(app) = app.read().await.clone() else {
        return vec![];
    };

    app.views
        .iter()
        .filter(|&v| {
            opt_include.is_none_or(|ts| ts.table_is_allowed(&TableReference::parse_str(&v.name)))
        })
        .map(|v| ListDatasetElement {
            table: TableReference::parse_str(&v.name)
                .resolve(SPICE_DEFAULT_CATALOG, SPICE_DEFAULT_SCHEMA)
                .to_string(),
            can_search_documents: false,
            description: v.description.clone(),
            metadata: v.metadata.clone(),
        })
        .collect_vec()
}

/// Details about each dataset outputted by the [`ListDatasetsTool`] tool.
#[derive(Debug, Serialize, Deserialize)]
pub struct ListDatasetElement {
    pub table: String,
    pub can_search_documents: bool,
    pub description: Option<String>,
    pub metadata: HashMap<String, Value>,
}

impl ListDatasetElement {
    /// A pretty-printed version of the dataset element suitable LLM instructions.
    #[must_use]
    pub fn to_text_llms(&self) -> String {
        format!(
            "Dataset: {}\nDescription: {}\nMetadata: {}",
            self.table,
            self.description.as_deref().unwrap_or("None"),
            self.metadata
                .iter()
                .map(|(k, v)| format!("{k}: {v}"))
                .join(", ")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spicepod::semantic::{Column, FullTextSearchConfig};

    fn dataset(columns: Vec<Column>) -> Dataset {
        let mut d = Dataset::new("s3://bucket/nation/", "nation");
        d.columns = columns;
        d
    }

    #[test]
    fn full_text_search_columns_make_a_dataset_searchable() {
        let fts_only = dataset(vec![
            Column::new("n_comment").with_full_text_search(FullTextSearchConfig::enabled()),
        ]);
        assert!(is_searchable(&fts_only));

        let fts_disabled = dataset(vec![
            Column::new("n_comment").with_full_text_search(FullTextSearchConfig::disabled()),
        ]);
        assert!(!is_searchable(&fts_disabled));

        let plain = dataset(vec![Column::new("n_comment")]);
        assert!(!is_searchable(&plain));
    }
}
