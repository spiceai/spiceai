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

//! Stateless questions the runtime asks about the engine's own tables,
//! catalogs and transactions.
//!
//! The runtime cannot name the engine's concrete types without compiling the
//! engine into itself, so the engine crate registers these functions at link
//! time, the same way it registers itself in
//! [`crate::DATA_ACCELERATOR_REGISTRATIONS`]. They hold no state: each answers
//! from the value it is given, so no startup step has to install them.

use std::any::Any;
use std::sync::Arc;

use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::Statistics;
use linkme::distributed_slice;
use runtime_request_context::RequestContext;
use spice_table::LayerWalk;

use crate::catalog::MetadataSchema;
use crate::store::AcceleratedStore;

/// `schema` as one of the engine's metastore-backed catalog schemas.
pub type MetadataSchemaLookup = fn(Arc<dyn SchemaProvider>) -> Option<Arc<dyn MetadataSchema>>;

/// The engine's answers about values that may be its own.
pub struct EngineHooks {
    /// The handle for `provider` when it is itself one of the engine's tables;
    /// wrapper layers are not peeled.
    pub store: fn(&dyn TableProvider) -> Option<Arc<dyn AcceleratedStore>>,
    /// The handle for the first engine table found walking `provider`'s layers.
    pub find_store: fn(&dyn TableProvider, LayerWalk) -> Option<Arc<dyn AcceleratedStore>>,
    /// Whether `provider` is itself one of the engine's tables.
    pub is_engine_table: fn(&dyn TableProvider) -> bool,
    /// Whether the write target is known to retain duplicate rows on append.
    pub append_keeps_duplicates: fn(&dyn TableProvider) -> bool,
    /// Whether `creator` is the engine's partition creator.
    pub is_engine_partition_creator: fn(&dyn Any) -> bool,
    /// The read lag of the partitions `creator` creates when it is the engine's
    /// partition creator (see [`AcceleratedStore::read_lag`]).
    pub partition_read_lag: fn(&dyn Any) -> Option<std::time::Duration>,
    /// Optimizer statistics for `provider` when it is one of the engine's tables.
    pub optimizer_table_statistics: fn(&dyn TableProvider) -> Option<Statistics>,
    /// Whether `catalog` is one of the engine's catalogs, looking through the
    /// runtime's refreshing and composed catalog wrappers.
    pub is_engine_catalog: fn(&dyn CatalogProvider) -> bool,
    /// `schema` as one of the engine's metastore-backed catalog schemas.
    pub metadata_schema: MetadataSchemaLookup,
    /// Whether `request_context` carries one of the engine's transactions.
    pub has_active_transaction: fn(&RequestContext) -> bool,
}

#[distributed_slice]
pub static ENGINE_HOOKS: [EngineHooks] = [..];

#[must_use]
pub fn engine_store(provider: &dyn TableProvider) -> Option<Arc<dyn AcceleratedStore>> {
    ENGINE_HOOKS
        .iter()
        .find_map(|hooks| (hooks.store)(provider))
}

#[must_use]
pub fn find_engine_store(
    provider: &dyn TableProvider,
    walk: LayerWalk,
) -> Option<Arc<dyn AcceleratedStore>> {
    ENGINE_HOOKS
        .iter()
        .find_map(|hooks| (hooks.find_store)(provider, walk))
}

/// How long after a write to `provider` has published a query can still be
/// answered from the table as it was before the write: what the engine table
/// found walking `provider`'s layers answers now ([`AcceleratedStore::read_lag`]),
/// or, for a partitioned table, what its engine gives every partition. Zero for a
/// table of no engine.
#[must_use]
pub fn read_lag(provider: &dyn TableProvider, walk: LayerWalk) -> std::time::Duration {
    if let Some(store) = find_engine_store(provider, walk) {
        return store.read_lag();
    }
    spice_table::find_concrete::<runtime_table_partition::provider::PartitionTableProvider>(
        provider, walk,
    )
    .and_then(|partitioned| {
        let creator: &dyn Any = partitioned.creator().as_ref();
        ENGINE_HOOKS
            .iter()
            .find_map(|hooks| (hooks.partition_read_lag)(creator))
    })
    .unwrap_or_default()
}

#[must_use]
pub fn is_engine_table(provider: &dyn TableProvider) -> bool {
    ENGINE_HOOKS
        .iter()
        .any(|hooks| (hooks.is_engine_table)(provider))
}

/// Only skip superseded-row accounting when the engine can rule out a
/// conflict. Missing constraints on a wrapper do not imply a keyless table.
#[must_use]
pub fn append_keeps_duplicates(provider: &dyn TableProvider) -> bool {
    ENGINE_HOOKS
        .iter()
        .any(|hooks| (hooks.append_keeps_duplicates)(provider))
}

#[must_use]
pub fn is_engine_partition_creator(creator: &dyn Any) -> bool {
    ENGINE_HOOKS
        .iter()
        .any(|hooks| (hooks.is_engine_partition_creator)(creator))
}

#[must_use]
pub fn engine_table_statistics(provider: &dyn TableProvider) -> Option<Statistics> {
    ENGINE_HOOKS
        .iter()
        .find_map(|hooks| (hooks.optimizer_table_statistics)(provider))
}

#[must_use]
pub fn is_engine_catalog(catalog: &dyn CatalogProvider) -> bool {
    ENGINE_HOOKS
        .iter()
        .any(|hooks| (hooks.is_engine_catalog)(catalog))
}

#[must_use]
pub fn engine_metadata_schema(schema: &Arc<dyn SchemaProvider>) -> Option<Arc<dyn MetadataSchema>> {
    ENGINE_HOOKS
        .iter()
        .find_map(|hooks| (hooks.metadata_schema)(Arc::clone(schema)))
}

#[must_use]
pub fn has_engine_transaction(request_context: &RequestContext) -> bool {
    ENGINE_HOOKS
        .iter()
        .any(|hooks| (hooks.has_active_transaction)(request_context))
}
