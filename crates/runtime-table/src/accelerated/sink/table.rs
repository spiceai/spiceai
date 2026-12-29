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

use std::{pin::Pin, sync::Arc};

use arrow_schema::{DataType, SchemaRef};
use arrow_tools::{
    schema_evolution::is_widening_cast,
    type_rewrite::{TypeRewriteRules, normalize_for_comparison, rewrite_data_type},
};
use data_components::index_maintenance::perform_index_maintenance;
use datafusion::{
    catalog::TableProvider, execution::RecordBatchStream, logical_expr::dml::InsertOp,
    physical_plan::collect,
};
use runtime_datafusion::execution_plan::schema_cast::SchemaCastScanExec;
use runtime_table_partition::provider::PartitionTableProvider;
use spice_table::{Index, SpiceTable, WriteWindow};
use util::RetryError;

use crate::accelerated::{
    refresh_task::changes::schema_evolution_first_warn,
    refresh_task::retry_from_df_error,
    sink::{finalize_indexes, prepare_indexes, rollback_indexes},
};
use runtime_acceleration::dataupdate::StreamingDataUpdateExecutionPlan;
use runtime_component::schema_evolution::{SCHEMA_EVOLUTION_DETECTED, schema_evolution_labels};
use runtime_datafusion::error::find_datafusion_root;

/// What casting `input_schema` to `target_schema` does to each column.
#[derive(Debug, Default)]
struct SchemaCastChanges {
    /// Columns in the input that the target does not have; their values are dropped.
    dropped: Vec<String>,
    /// Columns whose target type is neither equal nor a lossless widening, and which
    /// the acceleration engine's own rewrites do not account for.
    narrowed: Vec<String>,
    /// Columns whose target type is exactly what the engine's creation-time rewrites
    /// produce from the input type. The cast still happens - precision outside what
    /// the engine can store is not retained - but the acceleration is not stale, and
    /// no `on_schema_change` policy can change the stored type.
    engine_normalized: Vec<String>,
}

impl SchemaCastChanges {
    fn is_empty(&self) -> bool {
        self.dropped.is_empty() && self.narrowed.is_empty() && self.engine_normalized.is_empty()
    }
}

/// Classifies what casting `input_schema` to `target_schema` would lose. Dictionary
/// encodings are normalized away first so a dictionary unwrap is not reported.
///
/// `engine_type_rewrites` are the rewrites the acceleration engine itself applies at
/// table creation, declared by `DataAccelerator::type_rewrite_rules`. A column whose
/// target type is what those rules produce is reported as `engine_normalized` rather
/// than `narrowed`: the engine derives that type from this very input, so the
/// acceleration is not lagging the source and no schema change can make the two
/// agree. It is still reported, because the cast is real - Cayenne/Vortex keeps
/// timestamps at microsecond precision, so a genuinely sub-microsecond source value
/// does not survive the write.
fn narrowing_schema_cast_changes(
    input_schema: &SchemaRef,
    target_schema: &SchemaRef,
    engine_type_rewrites: TypeRewriteRules,
) -> SchemaCastChanges {
    // Hot path: this runs once per insert. Identical schemas (the common
    // no-schema-change case) cannot narrow, so skip the two
    // `normalize_for_comparison` allocations entirely. A difference that only the
    // normalization resolves is neither pointer- nor structurally equal and still falls
    // through to the normalized comparison below (correctly reported as no-op).
    if Arc::ptr_eq(input_schema, target_schema) || input_schema == target_schema {
        return SchemaCastChanges::default();
    }
    // The same normalization `schema_evolution::classify` compares through, so the two
    // agree on what counts as a difference at all: a `Map` declaring its `entries` field
    // nullable is a declaration the Arrow layout forbids rather than a narrowing, and no
    // widening rule can reconcile it, so left in it would be warned about on every insert.
    let input = normalize_for_comparison(input_schema);
    let target = normalize_for_comparison(target_schema);

    let mut changes = SchemaCastChanges::default();
    // The normalization keeps the fields one to one and in order, so a field's own type,
    // as the schema declares it, is at the same position.
    for (declared_input, input_field) in input_schema.fields().iter().zip(input.fields()) {
        // `Fields::find` rather than `Schema::field_with_name`: the miss is an ordinary
        // outcome here (a dropped column), and `field_with_name` builds a `Vec` of every
        // field name plus a formatted error to report it.
        let Some((target_index, target_field)) = target.fields().find(input_field.name()) else {
            changes.dropped.push(input_field.name().clone());
            continue;
        };
        let from = input_field.data_type();
        let to = target_field.data_type();
        if from == to
            || is_widening_cast(from, to)
            || is_expanded_view(
                declared_input.data_type(),
                target_schema.field(target_index).data_type(),
            )
        {
            continue;
        }
        let description = format!("{}: {from} -> {to}", input_field.name());
        // Ask the rules about this one type rather than rewriting the whole schema:
        // only a column that already looks narrowed can be explained by them.
        if rewrite_data_type(from, engine_type_rewrites) == *to {
            changes.engine_normalized.push(description);
        } else {
            changes.narrowed.push(description);
        }
    }
    changes
}

/// Whether `input` is the type a query's output gives a column stored as `stored`:
/// `DataFusion` expands a view column to the large type of its family there
/// (`optimizer.expand_views_at_output`), and only a column that is itself a view, not one
/// nested in a list or a struct or behind a dictionary. A load reads its source through a
/// query, so the rows of a view column arrive as that large type, and the write stores
/// them in the view column again, each value as it is: a value read from a view fits one.
fn is_expanded_view(input: &DataType, stored: &DataType) -> bool {
    matches!(
        (input, stored),
        (DataType::LargeUtf8, DataType::Utf8View) | (DataType::LargeBinary, DataType::BinaryView)
    )
}

/// Plan-level check (once per insert, not per batch) for silent narrowing through
/// [`SchemaCastScanExec`]: warns unconditionally - for every `on_schema_change`
/// policy - when the cast target drops columns present in the input plan schema or
/// casts them to a type that is not a lossless widening.
///
/// A cast the engine's own rewrites account for is reported separately and only
/// once per dataset and change, because it repeats on every refresh for the life of
/// the table and no operator action will stop it.
fn warn_on_narrowing_schema_cast(
    dataset: &str,
    input_schema: &SchemaRef,
    target_schema: &SchemaRef,
    engine_type_rewrites: TypeRewriteRules,
) {
    let changes = narrowing_schema_cast_changes(input_schema, target_schema, engine_type_rewrites);
    if changes.is_empty() {
        return;
    }

    if !changes.engine_normalized.is_empty() {
        let normalized = changes.engine_normalized.join(", ");
        if schema_evolution_first_warn(format!("{dataset}|engine_normalized|{normalized}")) {
            tracing::warn!(
                dataset = %dataset,
                "TableSink: the acceleration engine for {dataset} cannot store the source type of [{normalized}] and rewrote it when the table was created, so every write casts to the stored type and precision beyond it is not retained. The acceleration is not stale and `on_schema_change` cannot change the stored type; accelerate with an engine that supports the source type if the extra precision matters. See: https://spiceai.org/docs/components/data-accelerators"
            );
            SCHEMA_EVOLUTION_DETECTED.add(
                1,
                &schema_evolution_labels(dataset, "engine_normalized", "sink_engine_type_rewrite"),
            );
        }
    }

    if changes.dropped.is_empty() && changes.narrowed.is_empty() {
        return;
    }

    // Each case carries its own remediation, kept beside the change it answers so the
    // two cannot drift apart. Only the dropped-column case is answered by
    // `on_schema_change`: it adopts a source change when the change is a lossless
    // widening, which a narrowing is not by construction, so advising it for a narrowed
    // column sends operators through settings that cannot alter the stored type.
    let mut cases: Vec<(String, &str)> = Vec::new();
    if !changes.dropped.is_empty() {
        cases.push((
            format!("dropping columns [{}]", changes.dropped.join(", ")),
            "Set `on_schema_change` and restart Spice to evolve the accelerated table with the new columns",
        ));
    }
    if !changes.narrowed.is_empty() {
        cases.push((
            format!("narrowing column types [{}]", changes.narrowed.join(", ")),
            "The narrowed columns need an accelerated table built for the source's types; `on_schema_change` adopts only lossless widenings and will not change them",
        ));
    }
    let described: Vec<&str> = cases.iter().map(|(change, _)| change.as_str()).collect();
    let remedies: Vec<&str> = cases.iter().map(|(_, remedy)| *remedy).collect();
    tracing::warn!(
        dataset = %dataset,
        "TableSink: the accelerated table schema for {dataset} is behind the incoming data; the write cast is {}. Values in these columns are silently lost or lossily cast. {}. See: https://spiceai.org/docs/components/data-accelerators",
        described.join(" and "),
        remedies.join(". "),
    );
    SCHEMA_EVOLUTION_DETECTED.add(
        1,
        &schema_evolution_labels(dataset, "incompatible", "sink_narrowing_cast"),
    );
}

#[derive(Debug)]
pub(crate) struct TableSink {
    pub(super) table_provider: Arc<dyn TableProvider>,
    /// Additional indexes that receive write lifecycle hooks (`on_write_start`,
    /// `on_write_failed`, `on_write_complete`) but are **not** stored in the
    /// accelerator-side [`IndexLayer`].
    ///
    /// Used for external indexes (e.g. Elasticsearch) that must be maintained on
    /// the accelerator write path but must never be visible to the query optimizer.
    pub(super) sink_indexes: Vec<Arc<dyn Index + Send + Sync>>,
    /// The acceleration engine's own type rewrites, used to tell an engine-imposed
    /// type from a stale acceleration schema. Empty for engines that store the
    /// incoming types verbatim.
    pub(super) engine_type_rewrites: TypeRewriteRules,
    /// Names the dataset in the schema-cast diagnostics, and scopes the once-only
    /// engine-rewrite notice so two datasets of the same shape each get one.
    pub(super) dataset_name: String,
}

impl TableSink {
    pub fn new(table_provider: Arc<dyn TableProvider>, dataset_name: String) -> Self {
        Self {
            table_provider,
            sink_indexes: vec![],
            engine_type_rewrites: &[],
            dataset_name,
        }
    }

    pub fn with_sink_indexes(mut self, indexes: Vec<Arc<dyn Index + Send + Sync>>) -> Self {
        self.sink_indexes = indexes;
        self
    }

    pub fn with_engine_type_rewrites(mut self, rules: TypeRewriteRules) -> Self {
        self.engine_type_rewrites = rules;
        self
    }

    async fn providers_for_write_hooks(&self) -> Vec<Arc<dyn TableProvider>> {
        if let Some(p) = self.table_provider.downcast_ref::<PartitionTableProvider>() {
            p.partition_table_providers().await
        } else {
            vec![Arc::clone(&self.table_provider)]
        }
    }

    pub async fn insert_into(
        &self,
        record_batch_stream: Pin<Box<dyn RecordBatchStream + Send>>,
        overwrite: InsertOp,
        state: &datafusion::execution::SessionState,
    ) -> Result<(), RetryError<crate::accelerated::Error>> {
        let start = std::time::Instant::now();
        tracing::debug!(
            "TableSink::insert_into starting (overwrite: {:?})",
            overwrite
        );

        let target_schema = self.table_provider.schema();
        warn_on_narrowing_schema_cast(
            &self.dataset_name,
            &record_batch_stream.schema(),
            &target_schema,
            self.engine_type_rewrites,
        );
        let streaming_plan: Arc<dyn datafusion::physical_plan::ExecutionPlan> =
            Arc::new(StreamingDataUpdateExecutionPlan::new(record_batch_stream));
        let cast_plan: Arc<dyn datafusion::physical_plan::ExecutionPlan> =
            Arc::new(SchemaCastScanExec::new(streaming_plan, target_schema));

        tracing::debug!("TableSink: calling table_provider.insert_into to create execution plan");
        let plan_start = std::time::Instant::now();
        let insertion_plan = match self
            .table_provider
            .insert_into(state, cast_plan, overwrite)
            .await
        {
            Ok(plan) => {
                tracing::debug!(
                    "TableSink: insert_into returned execution plan in {:.2}s",
                    plan_start.elapsed().as_secs_f64()
                );
                plan
            }
            Err(e) => {
                tracing::error!("TableSink: insert_into failed to create plan: {e}");
                // A write refused while the writer lease renewal is late changed
                // nothing and is taken once the renewal lands. Any other plan the
                // table refuses is refused again.
                let refused_until_renewal =
                    crate::accelerated::write::dual_write::cayenne_refused_until_renewal(
                        &self.table_provider,
                        &e,
                    )
                    .await;
                let error = crate::accelerated::Error::FailedToWriteData {
                    source: find_datafusion_root(e),
                };
                return Err(if refused_until_renewal {
                    RetryError::transient(error)
                } else {
                    RetryError::permanent(error)
                });
            }
        };

        tracing::debug!(
            "TableSink: executing insertion plan with collect() - this will read source and write to accelerator"
        );

        let providers_before_write = self.providers_for_write_hooks().await;

        // Collect all indexes that need write-lifecycle hooks: those embedded in
        // an index layer on the accelerator and any extra sink_indexes (e.g.
        // Elasticsearch indexes maintained externally to the accelerator storage).
        let provider_indexes_before: Vec<Arc<dyn Index + Send + Sync>> = providers_before_write
            .iter()
            .filter_map(|p| p.downcast_ref::<SpiceTable>())
            .flat_map(SpiceTable::indexes)
            .map(Arc::clone)
            .collect();

        // A replacing write drops source rows by not re-sending them, so an index backed by its
        // own store has to be told to clear rather than upsert (#12066).
        prepare_indexes(
            "TableSink",
            provider_indexes_before
                .iter()
                .chain(self.sink_indexes.iter()),
            WriteWindow::from(overwrite),
        )
        .await
        .map_err(retry_from_df_error)?;

        // The indexes that hold this write's entries until its input ends are published inside
        // the table's flip, not after the write, so search never trails what SQL returns.
        let publication = super::attach_publication(
            &self.table_provider,
            provider_indexes_before
                .iter()
                .chain(self.sink_indexes.iter()),
            WriteWindow::from(overwrite),
        );
        let collect_start = std::time::Instant::now();
        let collected = collect(insertion_plan, state.task_ctx()).await;
        drop(publication);
        if let Err(e) = collected {
            tracing::debug!(
                "TableSink: collect() failed after {:.2}s: {e}",
                collect_start.elapsed().as_secs_f64()
            );
            run_on_write_failed(&providers_before_write, &self.sink_indexes).await;
            return Err(retry_from_df_error(e));
        }

        // Perform post-write index maintenance (e.g., rebuild hash indexes) if the table supports it.
        // For partitioned tables each partition holds its own IndexedMemTable, so we iterate over
        // all partition providers after the insert has created any new partitions.
        let providers_after_write = self.providers_for_write_hooks().await;
        for provider in &providers_after_write {
            match perform_index_maintenance(provider.as_ref()).await {
                Ok(true) => {
                    tracing::debug!("TableSink: index maintenance completed successfully");
                }
                Ok(false) => {
                    // Table doesn't support index maintenance - this is expected for most tables
                }
                Err(e) => {
                    tracing::warn!(
                        "TableSink: index maintenance failed after write: {e}. Index may be stale until next refresh."
                    );
                    // Don't fail the write - data was successfully written, index rebuild is best-effort
                }
            }
        }

        // Call on_write_complete on every index in all providers and on sink_indexes.
        // Uses IF NOT EXISTS semantics: creates index after overwrite (new table),
        // no-op after append (index already exists). CDC skips this path entirely.
        let provider_indexes_after: Vec<Arc<dyn Index + Send + Sync>> = providers_after_write
            .iter()
            .filter_map(|p| p.downcast_ref::<SpiceTable>())
            .flat_map(SpiceTable::indexes)
            .map(Arc::clone)
            .collect();

        let finalized = finalize_indexes(
            "TableSink",
            provider_indexes_after
                .iter()
                .chain(self.sink_indexes.iter()),
        )
        .await;

        super::prepare_tables_for_reads(&providers_after_write).await;

        tracing::debug!(
            "TableSink::insert_into completed in {:.2}s (collect phase: {:.2}s)",
            start.elapsed().as_secs_f64(),
            collect_start.elapsed().as_secs_f64()
        );
        finalized.map_err(|error| super::after_commit(retry_from_df_error(error), overwrite))
    }
}

async fn run_on_write_failed(
    providers: &[Arc<dyn TableProvider>],
    sink_indexes: &[Arc<dyn Index + Send + Sync>],
) {
    let provider_indexes: Vec<Arc<dyn Index + Send + Sync>> = providers
        .iter()
        .filter_map(|p| p.downcast_ref::<SpiceTable>())
        .flat_map(SpiceTable::indexes)
        .map(Arc::clone)
        .collect();

    rollback_indexes(
        "TableSink",
        provider_indexes.iter().chain(sink_indexes.iter()),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use cayenne::CAYENNE_TYPE_REWRITE_RULES;

    /// A layer that changes nothing, as the layers a dataset stacks over its
    /// accelerator do for writes.
    #[derive(Debug)]
    struct PassThroughLayer;

    impl spice_table::TableLayer for PassThroughLayer {}

    /// A refresh's write leaves a Cayenne table prepared for the scans it
    /// releases, through the layers stacked over it: its scan view of the new
    /// snapshot (after an overwrite) or files (after an append) is built, with
    /// their statistics listed, by the time `insert_into` returns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refresh_write_prepares_a_cayenne_table_for_scans() {
        use arrow::array::{Int64Array, RecordBatch};
        use cayenne::metadata::{CreateTableOptions, VortexConfig};
        use cayenne::{CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        let dir = tempfile::tempdir().expect("temp dir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}",
                dir.path().join("catalog.db").display()
            ))
            .expect("catalog"),
        );
        catalog.init().await.expect("catalog init");
        let schema = schema(vec![Field::new("id", DataType::Int64, false)]);
        let table = Arc::new(
            CayenneTableProviderBuilder::new(
                Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                util::session_state::session_context().runtime_env(),
            )
            .create(CreateTableOptions {
                table_name: "prepared_after_refresh".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig {
                    inline_max_rows: 0,
                    ..VortexConfig::default()
                },
            })
            .await
            .expect("create table"),
        );
        table.init_scan_view_cache();
        let layered: Arc<dyn TableProvider> = SpiceTable::over(
            Arc::new(PassThroughLayer),
            Arc::clone(&table) as Arc<dyn TableProvider>,
        );
        let sink = TableSink::new(layered, "prepared_after_refresh".to_string());
        let stream = |ids: Vec<i64>| -> Pin<Box<dyn RecordBatchStream + Send>> {
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
                    .expect("batch");
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&schema),
                futures::stream::iter([Ok(batch)]),
            ))
        };

        for (write, op, ids) in [
            ("overwrite", InsertOp::Overwrite, vec![1, 2, 3]),
            ("append", InsertOp::Append, vec![4, 5]),
        ] {
            sink.insert_into(
                stream(ids),
                op,
                &util::session_state::session_context().state(),
            )
            .await
            .unwrap_or_else(|error| panic!("{write} failed: {error:?}"));
            assert!(
                table.scan_view_is_prepared(),
                "a completed {write} must leave the table's scan view and listing built"
            );
        }
    }

    /// A partitioned Cayenne table as the accelerator builds it: the partitioned
    /// table under a poly layer and an index layer, so no sink holds it directly.
    struct LayeredPartitionedCayenne {
        _dir: tempfile::TempDir,
        schema: SchemaRef,
        partitioned: Arc<PartitionTableProvider>,
        layered: Arc<dyn TableProvider>,
    }

    impl LayeredPartitionedCayenne {
        async fn new() -> Self {
            use std::collections::HashMap;

            use cayenne::metadata::{CreateTableOptions, VortexConfig};
            use cayenne::{CayenneCatalog, CayennePartitionCreator, MetadataCatalog};
            use data_components::poly::PolyTableProvider;
            use datafusion::logical_expr::col;
            use datafusion_table_providers::UnsupportedTypeAction;
            use runtime_table_partition::expression::PartitionedBy;

            let schema = schema(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("k", DataType::Utf8, false),
            ]);
            let dir = tempfile::tempdir().expect("temp dir");
            let catalog = Arc::new(
                CayenneCatalog::new(format!(
                    "sqlite://{}",
                    dir.path().join("catalog.db").display()
                ))
                .expect("catalog"),
            );
            catalog.init().await.expect("catalog init");
            let data_path = dir.path().join("data");
            std::fs::create_dir_all(&data_path).expect("data dir");
            let vortex_config = VortexConfig {
                inline_max_rows: 0,
                ..VortexConfig::default()
            };
            let table_id = catalog
                .create_table(CreateTableOptions {
                    table_name: "partitioned_after_refresh".to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: data_path.display().to_string(),
                    partition_column: Some("k".to_string()),
                    vortex_config: vortex_config.clone(),
                })
                .await
                .expect("partitioned table registers");
            let partition_by = vec![PartitionedBy {
                name: "k".to_string(),
                expression: col("k"),
            }];
            let creator = Arc::new(
                CayennePartitionCreator::new(
                    "partitioned_after_refresh".to_string(),
                    data_path,
                    partition_by.clone(),
                    Arc::clone(&schema),
                    Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                    table_id,
                    UnsupportedTypeAction::Error,
                    Vec::new(),
                    None,
                    vortex_config,
                    None,
                    Vec::new(),
                    None,
                    util::session_state::session_context().runtime_env(),
                )
                .with_direct_partition_writes(),
            );
            let partitioned = Arc::new(
                PartitionTableProvider::new(creator, partition_by, Arc::clone(&schema))
                    .await
                    .expect("partitioned provider"),
            );
            let write = Arc::clone(&partitioned) as Arc<dyn TableProvider>;
            let poly = Arc::new(PolyTableProvider::new_with_schema_metadata(
                Arc::clone(&write),
                write,
                HashMap::new(),
            ))
            .into_table() as Arc<dyn TableProvider>;
            let layered = SpiceTable::over(Arc::new(spice_table::IndexLayer::new()), poly);
            Self {
                _dir: dir,
                schema,
                partitioned,
                layered,
            }
        }

        fn rows(&self, rows: &[(i64, &str)]) -> Pin<Box<dyn RecordBatchStream + Send>> {
            use arrow::array::{Int64Array, RecordBatch, StringArray};
            use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

            let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
            let keys: Vec<&str> = rows.iter().map(|(_, key)| *key).collect();
            let batch = RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(keys)),
                ],
            )
            .expect("batch");
            Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                futures::stream::iter([Ok(batch)]),
            ))
        }

        /// Whether each partition's scan view and listing are built, sorted.
        async fn partitions_prepared(&self) -> Vec<bool> {
            let mut prepared: Vec<bool> = self
                .partitioned
                .partition_table_providers()
                .await
                .iter()
                .map(|partition| {
                    partition
                        .downcast_ref::<cayenne::CayenneTableProvider>()
                        .expect("a Cayenne partition")
                        .scan_view_is_prepared()
                })
                .collect();
            prepared.sort_unstable();
            prepared
        }
    }

    /// The same for every partition of a partitioned Cayenne table under the
    /// layers the accelerator stacks over it, the partitions a write creates
    /// included.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refresh_write_prepares_every_partition_of_a_layered_cayenne_table() {
        let table = LayeredPartitionedCayenne::new().await;
        let sink = TableSink::new(
            Arc::clone(&table.layered),
            "partitioned_after_refresh".to_string(),
        );

        // The append reaches a partition the overwrite did not create.
        for (write, op, rows, partitions) in [
            (
                "overwrite",
                InsertOp::Overwrite,
                vec![(1, "a"), (2, "b")],
                2,
            ),
            ("append", InsertOp::Append, vec![(3, "c")], 3),
        ] {
            sink.insert_into(
                table.rows(&rows),
                op,
                &util::session_state::session_context().state(),
            )
            .await
            .unwrap_or_else(|error| panic!("{write} failed: {error:?}"));
            assert_eq!(
                table.partitions_prepared().await,
                vec![true; partitions],
                "a completed {write} must leave every partition's scan view and listing built"
            );
        }
    }

    /// The same when the partitioned table is the parent of synchronized
    /// datasets, written through `MultiSink`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn synchronized_refresh_write_prepares_every_partition_of_a_layered_cayenne_table() {
        let table = LayeredPartitionedCayenne::new().await;
        let copy = LayeredPartitionedCayenne::new().await;
        let (owner, _, _) = crate::accelerated::drain_tests::table().await;
        let mut sink =
            super::super::AccelerationSink::new(Arc::clone(&table.layered), "parent".into());
        sink.add_synchronized_table(
            crate::accelerated::synchronized_table::SynchronizedTable::from(
                &owner,
                Arc::clone(&copy.layered),
                datafusion::common::TableReference::bare("copy"),
            ),
        );

        for (write, op, rows, partitions) in [
            (
                "overwrite",
                InsertOp::Overwrite,
                vec![(1, "a"), (2, "b")],
                2,
            ),
            ("append", InsertOp::Append, vec![(3, "c")], 3),
        ] {
            sink.insert_into(
                table.rows(&rows),
                op,
                &super::super::RefreshWrite::default(),
            )
            .await
            .unwrap_or_else(|error| panic!("{write} failed: {error:?}"));
            assert_eq!(
                copy.partitions_prepared().await,
                vec![true; partitions],
                "copy after {write}"
            );
            assert_eq!(
                table.partitions_prepared().await,
                vec![true; partitions],
                "a completed {write} must leave every partition's scan view and listing built"
            );
        }
    }

    /// A refresh resumes after the newest row stored, so rows it stored before it
    /// failed would hide the older ones it had not read (#17495): while it reads,
    /// and once its source fails, neither the dataset's own Cayenne table nor a
    /// synchronized one holds any of its rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refresh_that_fails_part_way_stores_no_row_in_any_table() {
        use crate::accelerated::synchronized_table::SynchronizedTable;
        use arrow::array::{Int64Array, RecordBatch};
        use cayenne::metadata::{CreateTableOptions, VortexConfig};
        use cayenne::{CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog};
        use datafusion::error::DataFusionError;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

        const PUBLISH_INTERVAL_MS: u64 = 100;

        async fn rows(table: &Arc<dyn TableProvider>) -> usize {
            util::session_state::session_context()
                .read_table(Arc::clone(table))
                .expect("read table")
                .count()
                .await
                .expect("count")
        }

        let dir = tempfile::tempdir().expect("temp dir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}",
                dir.path().join("catalog.db").display()
            ))
            .expect("catalog"),
        );
        catalog.init().await.expect("catalog init");
        let schema = schema(vec![Field::new("id", DataType::Int64, false)]);
        let batch = |ids: Vec<i64>| {
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(ids))])
                .expect("batch")
        };

        let mut tables: Vec<Arc<dyn TableProvider>> = Vec::new();
        for name in ["events", "events_copy"] {
            let table: Arc<dyn TableProvider> = Arc::new(
                CayenneTableProviderBuilder::new(
                    Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                    util::session_state::session_context().runtime_env(),
                )
                .create(CreateTableOptions {
                    table_name: name.to_string(),
                    schema: Arc::clone(&schema),
                    primary_key: vec![],
                    on_conflict: None,
                    base_path: dir.path().join(name).to_string_lossy().to_string(),
                    partition_column: None,
                    vortex_config: VortexConfig {
                        stream_publish_interval_ms: PUBLISH_INTERVAL_MS,
                        ..VortexConfig::default()
                    },
                })
                .await
                .expect("create table"),
            );
            // A stored row: a first load is written whole whoever writes it.
            TableSink::new(Arc::clone(&table), name.to_string())
                .insert_into(
                    Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&schema),
                        futures::stream::iter([Ok(batch(vec![100]))]),
                    )),
                    InsertOp::Append,
                    &util::session_state::session_context().state(),
                )
                .await
                .expect("seed");
            tables.push(table);
        }
        let (parent, _, _) = crate::accelerated::drain_tests::table().await;
        let mut sink =
            super::super::AccelerationSink::new(Arc::clone(&tables[0]), "events".to_string());
        sink.add_synchronized_table(SynchronizedTable::from(
            &parent,
            Arc::clone(&tables[1]),
            datafusion::common::TableReference::bare("events_copy"),
        ));

        let (source, receiver) = tokio::sync::mpsc::unbounded_channel();
        source.send(Ok(batch(vec![1, 2]))).expect("source open");
        let input = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            tokio_stream::wrappers::UnboundedReceiverStream::new(receiver),
        ));
        let write = tokio::spawn(async move {
            sink.insert_into(
                input,
                InsertOp::Append,
                &super::super::RefreshWrite {
                    as_one_write: true,
                    ..Default::default()
                },
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(PUBLISH_INTERVAL_MS * 10)).await;
        for table in &tables {
            assert_eq!(rows(table).await, 1, "no new row while the refresh reads");
        }
        source
            .send(Err(DataFusionError::Execution(
                "source connection closed".to_string(),
            )))
            .expect("source open");
        let error = write.await.expect("join").expect_err("the source failed");
        assert!(
            matches!(
                &error,
                RetryError::Transient {
                    err: crate::accelerated::Error::UnableToGetDataFromConnector { source },
                    ..
                } if source.to_string().contains("source connection closed")
            ),
            "unexpected refresh error: {error:?}"
        );
        for table in &tables {
            assert_eq!(rows(table).await, 1, "no new row after the refresh failed");
        }
    }

    /// `DuckDB`'s normalization of a timezone-aware timestamp to microseconds — the
    /// engine rewrite these tests exercise. Spelled out rather than imported because
    /// the `DuckDB` accelerator sits above this crate.
    static DUCKDB_LIKE_RULES: TypeRewriteRules =
        &[&arrow_tools::type_rewrite::TimestampTzToMicrosecond];

    fn schema(fields: Vec<Field>) -> SchemaRef {
        Arc::new(Schema::new(fields))
    }

    #[test]
    fn narrowing_cast_detects_dropped_and_narrowed_columns() {
        let input = schema(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Float64, true),
        ]);
        let target = schema(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ]);

        let changes = narrowing_schema_cast_changes(&input, &target, &[]);
        assert_eq!(changes.dropped, ["c".to_string()]);
        assert_eq!(changes.narrowed, ["a: Int64 -> Int32".to_string()]);
        assert_eq!(changes.engine_normalized, [] as [String; 0]);
    }

    #[test]
    fn narrowing_cast_ignores_widening_extra_target_columns_and_dictionary_unwrap() {
        let input = schema(vec![
            Field::new("a", DataType::Int32, false),
            Field::new(
                "b",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
        ]);
        // Target widens `a`, stores `b` as plain Utf8, and carries an extra
        // accelerator-side column - none of these lose data on the write path.
        let target = schema(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
            Field::new("extra", DataType::Utf8, true),
        ]);

        let changes = narrowing_schema_cast_changes(&input, &target, &[]);
        assert!(changes.is_empty(), "{changes:?}");
    }

    /// A load reads its source through a query, whose output gives a view column as the
    /// large type of its family; writing that back into the view column narrows nothing.
    /// Only that pair is exempt: the other way, another family, a view inside a list, and
    /// a dictionary on either side are not what a query's output makes of a view, and are
    /// reported as before.
    #[test]
    fn narrowing_cast_ignores_a_view_column_given_as_its_large_type() {
        let list = |element: DataType| DataType::List(Arc::new(Field::new("item", element, true)));
        let input = schema(vec![
            Field::new("text", DataType::LargeUtf8, true),
            Field::new("bytes", DataType::LargeBinary, true),
            Field::new("small_text", DataType::Utf8, true),
            Field::new("small_bytes", DataType::Binary, true),
        ]);
        let target = schema(vec![
            Field::new("text", DataType::Utf8View, true),
            Field::new("bytes", DataType::BinaryView, true),
            Field::new("small_text", DataType::Utf8View, true),
            Field::new("small_bytes", DataType::BinaryView, true),
        ]);

        let changes = narrowing_schema_cast_changes(&input, &target, &[]);
        assert_eq!(changes.narrowed, [] as [String; 0]);
        assert_eq!(changes.dropped, [] as [String; 0]);
        assert_eq!(changes.engine_normalized, [] as [String; 0]);

        let input = schema(vec![
            Field::new("to_small", DataType::Utf8View, true),
            Field::new("to_bytes", DataType::LargeUtf8, true),
            Field::new("to_text", DataType::LargeBinary, true),
            Field::new("to_large", DataType::Utf8View, true),
            Field::new("listed", list(DataType::LargeUtf8), true),
            Field::new(
                "keyed",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeUtf8)),
                true,
            ),
            Field::new("to_keyed", DataType::LargeUtf8, true),
        ]);
        let target = schema(vec![
            Field::new("to_small", DataType::Utf8, true),
            Field::new("to_bytes", DataType::BinaryView, true),
            Field::new("to_text", DataType::Utf8View, true),
            Field::new("to_large", DataType::LargeUtf8, true),
            Field::new("listed", list(DataType::Utf8View), true),
            Field::new("keyed", DataType::Utf8View, true),
            Field::new(
                "to_keyed",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
                true,
            ),
        ]);
        let changes = narrowing_schema_cast_changes(&input, &target, &[]);
        assert_eq!(
            changes.narrowed,
            [
                "to_small: Utf8View -> Utf8".to_string(),
                "to_bytes: LargeUtf8 -> BinaryView".to_string(),
                "to_text: LargeBinary -> Utf8View".to_string(),
                "to_large: Utf8View -> LargeUtf8".to_string(),
                "listed: List(LargeUtf8) -> List(Utf8View)".to_string(),
                "keyed: LargeUtf8 -> Utf8View".to_string(),
                "to_keyed: LargeUtf8 -> Utf8View".to_string(),
            ]
        );
        assert_eq!(changes.dropped, [] as [String; 0]);
        assert_eq!(changes.engine_normalized, [] as [String; 0]);
    }

    /// Regression test for #13549, insert-plan leg. The Arrow map layout forbids a nullable
    /// `entries` field, so a target that declares it correctly against a source that does not
    /// is not a narrowing - nothing is lost, because the two describe the same physical
    /// layout. No widening rule and no engine rewrite can reconcile the pair, so without the
    /// shared normalization this warns on every insert for a schema that never narrowed.
    #[test]
    fn a_map_entries_declaration_the_layout_forbids_is_not_a_narrowing() {
        let map_of = |entries_nullable: bool| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Field::new("keys", DataType::Utf8, false),
                            Field::new("values", DataType::Utf8, true),
                        ]
                        .into(),
                    ),
                    entries_nullable,
                )),
                false,
            )
        };
        let input = schema(vec![Field::new("headers", map_of(true), true)]);
        let target = schema(vec![Field::new("headers", map_of(false), true)]);

        let changes = narrowing_schema_cast_changes(&input, &target, &[]);
        assert!(changes.is_empty(), "{changes:?}");
    }

    /// `DuckDB`'s `TIMESTAMPTZ` is always microsecond-precision, so a Postgres
    /// `timestamptz` source column - inferred as `Timestamp(ns, "UTC")` - is stored
    /// and read back as µs. That cast is the engine's own, not the acceleration
    /// having fallen behind the source.
    #[test]
    fn engine_timestamp_rewrite_is_not_a_narrowing() {
        let input = schema(vec![Field::new(
            "created_at",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        )]);
        let target = schema(vec![Field::new(
            "created_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )]);

        let changes = narrowing_schema_cast_changes(&input, &target, DUCKDB_LIKE_RULES);
        assert!(changes.dropped.is_empty(), "{:?}", changes.dropped);
        assert!(changes.narrowed.is_empty(), "{:?}", changes.narrowed);
        // Not silent: the cast still happens, so it is reported as the engine's own
        // normalization rather than as the acceleration being stale.
        assert_eq!(
            changes.engine_normalized,
            [r#"created_at: Timestamp(ns, "UTC") -> Timestamp(µs, "UTC")"#.to_string()]
        );

        // Without the engine's rules the same pair is a narrowing - which is what
        // makes the assertion above evidence rather than a schema that never differed.
        let without_rules = narrowing_schema_cast_changes(&input, &target, &[]);
        assert_eq!(
            without_rules.narrowed,
            [r#"created_at: Timestamp(ns, "UTC") -> Timestamp(µs, "UTC")"#.to_string()]
        );
        assert_eq!(without_rules.engine_normalized, [] as [String; 0]);
    }

    /// The rewrite rules must not swallow a real narrowing that happens to sit beside
    /// one they explain.
    #[test]
    fn engine_rewrites_do_not_suppress_a_genuine_narrowing() {
        let input = schema(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            Field::new("count", DataType::Int64, false),
            Field::new("only_in_source", DataType::Utf8, true),
        ]);
        let target = schema(vec![
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("count", DataType::Int32, false),
        ]);

        let changes = narrowing_schema_cast_changes(&input, &target, DUCKDB_LIKE_RULES);
        assert_eq!(changes.dropped, ["only_in_source".to_string()]);
        assert_eq!(changes.narrowed, ["count: Int64 -> Int32".to_string()]);
        assert_eq!(
            changes.engine_normalized,
            [r#"ts: Timestamp(ns, "UTC") -> Timestamp(µs, "UTC")"#.to_string()]
        );
    }

    /// The rules descend into nested types, matching how the engine rewrites a schema.
    #[test]
    fn engine_rewrites_apply_inside_nested_types() {
        let nested = |unit: TimeUnit| {
            DataType::Struct(
                vec![Field::new(
                    "at",
                    DataType::Timestamp(unit, Some("UTC".into())),
                    true,
                )]
                .into(),
            )
        };
        // Nanosecond, not Second: Second -> Microsecond is a lossless widening, so it
        // never reaches the engine-rewrite check and the test would pass vacuously.
        let input = schema(vec![Field::new(
            "event",
            nested(TimeUnit::Nanosecond),
            true,
        )]);
        let target = schema(vec![Field::new(
            "event",
            nested(TimeUnit::Microsecond),
            true,
        )]);

        let changes = narrowing_schema_cast_changes(&input, &target, DUCKDB_LIKE_RULES);
        assert!(changes.dropped.is_empty(), "{:?}", changes.dropped);
        assert!(changes.narrowed.is_empty(), "{:?}", changes.narrowed);
        assert_eq!(changes.engine_normalized.len(), 1);
    }

    /// An engine only excuses the rewrites it actually performs. `DuckDB` keeps the
    /// precision of a timezone-naive timestamp, so a µs target for a ns source there
    /// is a real narrowing and must still be reported.
    #[test]
    fn an_engine_rewrite_it_does_not_perform_is_still_a_narrowing() {
        let input = schema(vec![Field::new(
            "naive",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]);
        let target = schema(vec![Field::new(
            "naive",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )]);

        let changes = narrowing_schema_cast_changes(&input, &target, DUCKDB_LIKE_RULES);
        assert_eq!(
            changes.narrowed,
            ["naive: Timestamp(ns) -> Timestamp(µs)".to_string()]
        );
        assert_eq!(changes.engine_normalized, [] as [String; 0]);
    }

    /// A Cayenne table created before the engine preserved timestamp units still
    /// stores microseconds. Its rules must keep explaining that stored type after
    /// upgrade, or the first write against an unchanged `PostgreSQL` `timestamptz`
    /// source reports the acceleration as stale — and on the CDC path stops
    /// replication outright. Regression test for
    /// <https://github.com/spiceai/spiceai/issues/13018>.
    #[test]
    fn cayenne_still_explains_a_pre_existing_microsecond_table() {
        let ts = |unit: TimeUnit| DataType::Timestamp(unit, Some("UTC".into()));
        let input = schema(vec![Field::new(
            "created_at",
            ts(TimeUnit::Nanosecond),
            true,
        )]);
        let target = schema(vec![Field::new(
            "created_at",
            ts(TimeUnit::Microsecond),
            true,
        )]);

        let changes = narrowing_schema_cast_changes(&input, &target, CAYENNE_TYPE_REWRITE_RULES);
        assert!(changes.narrowed.is_empty(), "{:?}", changes.narrowed);
        assert_eq!(
            changes.engine_normalized,
            [r#"created_at: Timestamp(ns, "UTC") -> Timestamp(µs, "UTC")"#.to_string()]
        );
    }

    /// The compatibility rule above must not reach a table created now, which stores
    /// the source's own unit: identical schemas cast nothing, so there is nothing to
    /// excuse and no warning to emit.
    #[test]
    fn a_nanosecond_cayenne_table_casts_nothing_at_all() {
        let ns = schema(vec![Field::new(
            "created_at",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        )]);

        let changes = narrowing_schema_cast_changes(&ns, &ns, CAYENNE_TYPE_REWRITE_RULES);
        assert!(changes.is_empty(), "{changes:?}");
    }

    /// The ids a table answers, sorted.
    async fn table_ids(table: &Arc<dyn TableProvider>) -> Vec<i64> {
        use arrow::array::{Array, Int64Array};
        let ctx = util::session_state::session_context();
        let plan = table
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("scan should plan");
        let mut ids: Vec<i64> = collect(plan, ctx.task_ctx())
            .await
            .expect("scan should run")
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id column is Int64");
                (0..column.len())
                    .map(|row| column.value(row))
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// How long a test waits for something that must happen.
    const WAIT: std::time::Duration = std::time::Duration::from_secs(30);

    /// How long a test watches for something that must not happen.
    const WATCH: std::time::Duration = std::time::Duration::from_millis(250);

    /// What `wait` resolves to, or a panic naming `what` once [`WAIT`] has passed.
    async fn within<T>(what: &str, wait: impl Future<Output = T>) -> T {
        tokio::time::timeout(WAIT, wait)
            .await
            .unwrap_or_else(|_| panic!("timed out after {WAIT:?} waiting for {what}"))
    }

    /// A write's input that sends `ids`, then, when the sink asks for more, says
    /// so on `asked` and does not end until `release`.
    fn input_that_ends_on_release(
        schema: &SchemaRef,
        ids: Vec<i64>,
        asked: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) -> Pin<Box<dyn RecordBatchStream + Send>> {
        use arrow::array::{Int64Array, RecordBatch};
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::StreamExt;

        let batch = RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int64Array::from(ids))])
            .expect("batch");
        let end = futures::stream::once(async move {
            asked.notify_one();
            release.notified().await;
        })
        .filter_map(|()| async { None::<datafusion::error::Result<RecordBatch>> });
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(schema),
            futures::stream::iter([Ok(batch)]).chain(end),
        ))
    }

    /// A refresh that overwrites a table with no index keeps its dataset out of the
    /// search cache only from the end of its write's input until the write returns
    /// (`refresh_task::publication`). That is correct only if the accelerator makes
    /// nothing of an overwrite readable before its input ends: an overwrite whose
    /// input has sent its rows and not ended must leave the table answering its
    /// old rows. (An append may publish as it reads, so it is fenced from before it
    /// starts and is not held to this.)
    async fn assert_publishes_only_after_its_input_ends(
        table: Arc<dyn TableProvider>,
        schema: &SchemaRef,
        name: &str,
    ) {
        let sink = Arc::new(TableSink::new(Arc::clone(&table), name.to_string()));
        let (asked, release) = (
            Arc::new(tokio::sync::Notify::new()),
            Arc::new(tokio::sync::Notify::new()),
        );
        release.notify_one();
        within(
            "the seeding write to return",
            sink.insert_into(
                input_that_ends_on_release(
                    schema,
                    vec![10, 11],
                    Arc::clone(&asked),
                    Arc::clone(&release),
                ),
                InsertOp::Overwrite,
                &util::session_state::session_context().state(),
            ),
        )
        .await
        .unwrap_or_else(|error| panic!("{name}: seeding failed: {error:?}"));
        assert_eq!(table_ids(&table).await, vec![10, 11], "{name}: seeded");

        for (write, op, ids, after) in [
            (
                "overwrite",
                InsertOp::Overwrite,
                vec![1, 2, 3],
                vec![1, 2, 3],
            ),
            (
                "second overwrite",
                InsertOp::Overwrite,
                vec![4, 5],
                vec![4, 5],
            ),
        ] {
            let before = table_ids(&table).await;
            let (asked, release) = (
                Arc::new(tokio::sync::Notify::new()),
                Arc::new(tokio::sync::Notify::new()),
            );
            let input =
                input_that_ends_on_release(schema, ids, Arc::clone(&asked), Arc::clone(&release));
            let pending = tokio::spawn({
                let sink = Arc::clone(&sink);
                async move {
                    sink.insert_into(input, op, &util::session_state::session_context().state())
                        .await
                }
            });
            within(
                "the write to take its rows and ask for more",
                asked.notified(),
            )
            .await;
            // The sink has taken every row and asked for more. No event says that a
            // writer will not publish before its input ends, so watch the table for
            // `WATCH` and fail at the first read that shows anything of the write.
            let watch_until = std::time::Instant::now() + WATCH;
            loop {
                assert_eq!(
                    within(
                        "a read of the table while the write waits for its input",
                        table_ids(&table),
                    )
                    .await,
                    before,
                    "{name}: the {write} must publish nothing before its input ends"
                );
                if std::time::Instant::now() >= watch_until {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            release.notify_one();
            within("the write to return", pending)
                .await
                .expect("the write task should not panic")
                .unwrap_or_else(|error| panic!("{name}: {write} failed: {error:?}"));
            assert_eq!(
                within("a read of the table after the write", table_ids(&table)).await,
                after,
                "{name}: {write} published"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cayenne_overwrite_publishes_nothing_before_its_input_ends() {
        use cayenne::metadata::{CreateTableOptions, VortexConfig};
        use cayenne::{CayenneCatalog, CayenneTableProviderBuilder, MetadataCatalog};

        let dir = tempfile::tempdir().expect("temp dir");
        let catalog = Arc::new(
            CayenneCatalog::new(format!(
                "sqlite://{}",
                dir.path().join("catalog.db").display()
            ))
            .expect("catalog"),
        );
        catalog.init().await.expect("catalog init");
        let schema = schema(vec![Field::new("id", DataType::Int64, false)]);
        let table = Arc::new(
            CayenneTableProviderBuilder::new(
                Arc::clone(&catalog) as Arc<dyn MetadataCatalog>,
                util::session_state::session_context().runtime_env(),
            )
            .create(CreateTableOptions {
                table_name: "publishes_at_input_end".to_string(),
                schema: Arc::clone(&schema),
                primary_key: vec![],
                on_conflict: None,
                base_path: dir.path().join("data").to_string_lossy().to_string(),
                partition_column: None,
                vortex_config: VortexConfig::default(),
            })
            .await
            .expect("create table"),
        );
        table.init_scan_view_cache();
        let layered: Arc<dyn TableProvider> = SpiceTable::over(
            Arc::new(PassThroughLayer),
            Arc::clone(&table) as Arc<dyn TableProvider>,
        );
        assert_publishes_only_after_its_input_ends(layered, &schema, "cayenne").await;
    }

    /// No test holds a partitioned table to publishing only at the end of its
    /// input, so a refresh fences it from before an overwrite starts. The check
    /// has to find the partitions under the layers and the `Poly` wrapper a
    /// dataset stacks over them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_partitioned_table_is_fenced_from_before_an_overwrite() {
        let table = LayeredPartitionedCayenne::new().await;
        let source = crate::federated::FederatedTable::new_unchecked(Arc::new(
            data_components::arrow::write::MemTable::try_new(
                Arc::clone(&table.schema),
                vec![vec![]],
            )
            .expect("mem table"),
        ));
        assert!(crate::accelerated::refresh_task::publishes_as_it_reads(
            InsertOp::Overwrite,
            &table.layered,
            &source,
            &[],
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_arrow_overwrite_publishes_nothing_before_its_input_ends() {
        let schema = schema(vec![Field::new("id", DataType::Int64, false)]);
        let table: Arc<dyn TableProvider> = Arc::new(
            data_components::arrow::write::MemTable::try_new(Arc::clone(&schema), vec![vec![]])
                .expect("mem table"),
        );
        assert_publishes_only_after_its_input_ends(table, &schema, "arrow").await;
    }
}
