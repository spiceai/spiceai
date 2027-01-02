/*
Copyright 2026 The Spice.ai OSS Authors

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

//! Runtime-side wrapper that lifts `AcceleratedTable` downcasting out of the
//! `runtime-cluster` crate — the trait impl must live here because both
//! `TablePartitionProvider` and `ExecutorRegistry` are external to this crate
//! (orphan rule).

use std::sync::Arc;

use app::App;
use tokio::sync::RwLock;

use arrow::datatypes::SchemaRef;
use datafusion::{catalog::TableProvider, common::TableReference, datasource::DefaultTableSource};
use datafusion_expr::TableScan;
use runtime_cluster::ExecutorRegistry;
use runtime_datafusion::analyzer_rule::{PartitionProviders, TablePartitionProvider};

use crate::accelerated::AcceleratedTable;

/// Wraps an [`ExecutorRegistry`] with the `AcceleratedTable`-specific
/// `should_partition` logic so it can be installed as a `TablePartitionProvider`.
#[derive(Debug)]
pub struct AcceleratedPartitionProvider {
    registry: Arc<ExecutorRegistry>,
    /// The app whose partitioned datasets and views the scheduler discovers.
    app: Option<Arc<RwLock<Option<Arc<App>>>>>,
}

impl AcceleratedPartitionProvider {
    #[must_use]
    pub fn from_registry(
        registry: Arc<ExecutorRegistry>,
        app: Option<Arc<RwLock<Option<Arc<App>>>>>,
    ) -> Self {
        Self { registry, app }
    }

    /// Whether `table` is a dataset or view the app partitions with
    /// `partition_by`, whose partitions the scheduler discovers. Assumed so
    /// while the app is being replaced.
    fn is_discovered(&self, table: &TableReference) -> bool {
        let Some(app) = &self.app else {
            return false;
        };
        let Ok(app) = app.try_read() else {
            return true;
        };
        app.as_deref()
            .is_some_and(|app| runtime_cluster::service::get_partition_config(app, table).is_some())
    }
}

/// The [`AcceleratedTable`] `table_provider` is or wraps, when the executors hold its rows.
/// A node-local table, such as `runtime.local_task_history`, holds this node's own rows
/// and is read where it is.
///
/// The registered provider for an accelerated dataset is decorated depending on its
/// configuration: a `FederatedTableProviderAdaptor` (`PolyTableProvider` engines),
/// a `MetadataEnrichedTableProvider` (datasets with column/table metadata such as
/// descriptions), an `IndexLayer` / `EmbeddingTable` (embedding or
/// full-text-search columns), or any nesting of these. We must see through all of
/// them — otherwise the coordinator skips partition distribution and silently
/// federates the read to the source. [`find_concrete_table_provider`] already knows
/// how to unwrap every such decorator.
fn executor_held_table(scan: &TableScan) -> Option<&AcceleratedTable> {
    let default = scan.source.downcast_ref::<DefaultTableSource>()?;
    executor_held(default.table_provider.as_ref())
}

/// [`executor_held_table`] of a registered provider.
pub(super) fn executor_held(table_provider: &dyn TableProvider) -> Option<&AcceleratedTable> {
    spice_table::find_layer::<AcceleratedTable>(table_provider, spice_table::LayerWalk::Read)
        .filter(|table| !table.is_node_local())
}

impl TablePartitionProvider for AcceleratedPartitionProvider {
    fn should_partition(&self, tbl: &TableScan) -> bool {
        executor_held_table(tbl).is_some()
    }

    /// On a copy the executors share, every executor holds every row, and the
    /// partitions were discovered from the source, which can differ from the
    /// committed copy: a row whose value has left the source, or not reached it
    /// yet when discovered, is in no listed partition until the next refresh.
    fn reads_unlisted_partitions(&self, tbl: &TableScan) -> bool {
        executor_held_table(tbl).is_some_and(AcceleratedTable::executors_share)
            && self.is_discovered(&tbl.table_name)
    }

    fn get_partitions(
        &self,
        scan: &TableScan,
        schema: &SchemaRef,
    ) -> datafusion::error::Result<PartitionProviders> {
        let table = &scan.table_name;
        // On a copy the executors share, every executor holds every partition's
        // rows, so each scan keeps the filter for the partitions it reads.
        // Otherwise an executor holds only its assigned partitions, and the
        // filters are redundant and expensive to evaluate per row.
        let shared = executor_held_table(scan).is_some_and(AcceleratedTable::executors_share);
        let discovered = self.is_discovered(table);
        let providers = self
            .registry
            .resolve_accelerated_partitions(table, schema, discovered, shared)?;
        if shared {
            if !discovered {
                return Ok(providers);
            }
            return Ok(providers
                .into_iter()
                .map(|(provider, values)| {
                    (
                        provider,
                        values.into_iter().map(discovered_value_as_sql).collect(),
                    )
                })
                .collect());
        }
        Ok(providers
            .into_iter()
            .map(|(provider, _)| (provider, vec![]))
            .collect())
    }
}

/// A discovered partition value as the SQL the partition filter reads. Discovery
/// records each value as the text it displays as (`us-east`, `42`), and an executor
/// loads a partition by comparing its expression with that text as a string
/// literal; a quoted literal, which the filter casts to the expression's type,
/// selects the same rows on the scheduler.
fn discovered_value_as_sql(
    value: runtime_cluster::PartitionValue,
) -> runtime_cluster::PartitionValue {
    value
        .into_iter()
        .map(|(expression, text)| {
            let sql = text.map(|text| format!("'{}'", text.replace('\'', "''")));
            (expression, sql)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::common::DFSchema;
    use datafusion::prelude::SessionContext;
    use runtime_datafusion::analyzer_rule::partition_predicate;

    use super::discovered_value_as_sql;

    /// The filter built from a discovered value selects the rows the executor's
    /// load filter (`expression = '<text>'`) selects: text, with a quote in it,
    /// and an integer partition key read back from its text. A NULL stays NULL.
    #[test]
    fn a_discovered_value_filters_as_its_text() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("region", DataType::Utf8, true),
            Field::new("id", DataType::Int64, true),
        ]));
        let df_schema = DFSchema::try_from(Arc::clone(&schema)).expect("schema");
        let ctx = SessionContext::new();
        let parse = |sql: &str| ctx.parse_sql_expr(sql, &df_schema);
        let filter = |expression: &str, text: Option<&str>| {
            let value = discovered_value_as_sql(
                [(expression.to_string(), text.map(str::to_string))].into(),
            );
            partition_predicate(&value, &df_schema, parse)
                .expect("predicate")
                .expect("one predicate")
                .to_string()
        };
        assert_eq!(filter("region", Some("a")), "region = Utf8(\"a\")");
        assert_eq!(
            filter("region", Some("o'brien")),
            "region = Utf8(\"o'brien\")"
        );
        assert_eq!(filter("id", Some("42")), "id = CAST(Utf8(\"42\") AS Int64)");
        assert_eq!(filter("region", None), "region IS NULL");
    }
}
