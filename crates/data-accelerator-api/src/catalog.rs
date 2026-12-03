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

//! Engine catalogs as the runtime sees them: partition metadata, the tables a
//! catalog schema holds in its metastore, and the hook the engine's distributed
//! DDL/DML uses to resolve a table's partition expression.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::prelude::SessionContext;
use runtime_cluster::ExecutorRegistry;
use snafu::Snafu;

use crate::store::BoxError;

#[derive(Debug, Snafu)]
#[snafu(display(
    "Failed to read partition metadata for table {schema_name}.{table_name}: {source}"
))]
pub struct PartitionMetadataReadError {
    pub schema_name: String,
    pub table_name: String,
    pub source: BoxError,
}

/// An engine catalog schema whose tables live in the engine's metastore.
#[async_trait]
pub trait MetadataSchema: Send + Sync {
    /// The table already loaded under `name`, without consulting the metastore.
    fn table_sync(&self, name: &str) -> Option<Arc<dyn TableProvider>>;

    /// The short names of the metastore tables this schema selects.
    ///
    /// # Errors
    /// Returns an error if the metastore cannot list its tables.
    async fn selected_table_names(&self) -> Result<Vec<String>, BoxError>;

    /// Whether the table `full_name` (`schema/table`) has a primary key and an
    /// on-conflict behavior configured.
    ///
    /// # Errors
    /// Returns an error if the table's metadata cannot be read.
    async fn key_settings(&self, full_name: &str) -> Result<(bool, bool), BoxError>;
}

/// Resolves a table's partition expression the way the runtime does: from its
/// catalog, its table provider, and the cluster's partition metadata. The
/// runtime implements it; the engine's distributed DML calls it.
#[async_trait]
pub trait PartitionExprResolver: Send + Sync + std::fmt::Debug {
    /// # Errors
    /// Returns an error if the table's partition metadata cannot be read.
    async fn resolve(
        &self,
        ctx: &SessionContext,
        registry: &ExecutorRegistry,
        table: &TableReference,
    ) -> datafusion::error::Result<Option<String>>;
}

/// What the runtime knows about a catalog when it asks the engine to open it.
pub struct CatalogProviderRequest {
    pub catalog_name: Option<String>,
    /// The catalog's `params`, keyed by parameter name without the engine prefix.
    pub params: std::collections::HashMap<String, String>,
    pub adaptive_tuning: spicepod::component::runtime::AdaptiveTuning,
    pub runtime_params: std::collections::HashMap<String, String>,
    pub runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    pub table_selector: data_components::catalog_filter::TableSelector,
}
