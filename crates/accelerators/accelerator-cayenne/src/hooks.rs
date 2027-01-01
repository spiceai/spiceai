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

//! Cayenne's answers to the runtime's questions about Cayenne tables, catalogs
//! and transactions, registered at link time.

use std::any::Any;
use std::sync::Arc;

use cayenne::{CayennePartitionCreator, CayenneSchemaProvider, CayenneTableProvider};
use data_accelerator_api::hooks::{ENGINE_HOOKS, EngineHooks};
use data_accelerator_api::{AcceleratedStore, MetadataSchema};
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::Statistics;
use runtime_request_context::RequestContext;
use spice_table::LayerWalk;

use crate::store::{CayenneMetadataSchema, CayenneStore};

#[linkme::distributed_slice(ENGINE_HOOKS)]
static CAYENNE_HOOKS: EngineHooks = EngineHooks {
    store,
    find_store,
    is_engine_table,
    append_keeps_duplicates,
    is_engine_partition_creator,
    partition_read_lag,
    optimizer_table_statistics,
    is_engine_catalog,
    metadata_schema,
    has_active_transaction,
};

fn store(provider: &dyn TableProvider) -> Option<Arc<dyn AcceleratedStore>> {
    provider
        .downcast_ref::<CayenneTableProvider>()
        .map(CayenneStore::for_write)
}

fn find_store(provider: &dyn TableProvider, walk: LayerWalk) -> Option<Arc<dyn AcceleratedStore>> {
    spice_table::find_concrete::<CayenneTableProvider>(provider, walk).map(CayenneStore::for_write)
}

fn is_engine_table(provider: &dyn TableProvider) -> bool {
    provider.is::<CayenneTableProvider>()
}

fn append_keeps_duplicates(provider: &dyn TableProvider) -> bool {
    // Use the opened table's key, which can differ from the requested one.
    spice_table::find_concrete::<CayenneTableProvider>(provider, LayerWalk::Write).is_some_and(
        |table| {
            let metadata = table.metadata();
            metadata.primary_key.is_empty() && metadata.on_conflict.is_none()
        },
    )
}

fn is_engine_partition_creator(creator: &dyn Any) -> bool {
    creator.is::<CayennePartitionCreator>()
}

fn partition_read_lag(creator: &dyn Any) -> Option<std::time::Duration> {
    creator
        .downcast_ref::<CayennePartitionCreator>()
        .map(CayennePartitionCreator::read_lag)
}

fn optimizer_table_statistics(provider: &dyn TableProvider) -> Option<Statistics> {
    provider
        .downcast_ref::<CayenneTableProvider>()
        .and_then(CayenneTableProvider::optimizer_table_statistics)
}

fn is_engine_catalog(catalog: &dyn CatalogProvider) -> bool {
    cayenne::ddl::get_cayenne_provider(catalog).is_some()
}

fn metadata_schema(schema: Arc<dyn SchemaProvider>) -> Option<Arc<dyn MetadataSchema>> {
    schema
        .downcast_ref::<CayenneSchemaProvider>()
        .is_some()
        .then(|| Arc::new(CayenneMetadataSchema(schema)) as Arc<dyn MetadataSchema>)
}

fn has_active_transaction(request_context: &RequestContext) -> bool {
    request_context
        .extension::<cayenne::CayenneTransaction>()
        .is_some()
}
