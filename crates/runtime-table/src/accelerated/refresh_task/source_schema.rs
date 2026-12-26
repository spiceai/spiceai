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

//! A full refresh that takes a source schema change its dataset's
//! `on_schema_change` policy evolves in place.
//!
//! A dataset's provider is built at registration with the schema its source has then,
//! and every refresh reads through it. A column the source adds or widens later is
//! outside that provider: a full refresh keeps loading the old columns, or fails to
//! decode the new values (a JSON field inferred as `Null` that now holds strings), until
//! a restart registers the dataset again. Under a policy that evolves the change, a full
//! refresh instead reads the source's schema again, widens the accelerated table in place
//! as a restart would, and loads through a provider built for the new schema. From then
//! on every refresh reads the source through that provider, so none reads columns the
//! table has outgrown.

use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use arrow_tools::schema_evolution::{EvolutionContext, SchemaEvolution, classify};
use arrow_tools::type_rewrite::{TypeRewriteRules, rewrite_data_type};
use datafusion::datasource::TableProvider;
use runtime_acceleration::AccelerationSource;
use runtime_component::dataset::DatasetSpec;
use runtime_component::schema_evolution::evolution_allowed;
use runtime_datafusion::refresh_sql::{self, RefreshSQL};
use spice_table::LayerWalk;

use super::RefreshTask;
use super::changes::schema_evolution_first_warn;
use crate::refresh_source::RefreshSource;
use crate::table_provider_with_spicepod_metadata;

/// What a full refresh needs to read its source's current schema and evolve the
/// accelerated table to it.
#[derive(Clone)]
pub struct SourceSchemaEvolution {
    source: Arc<dyn RefreshSource>,
    dataset: Arc<DatasetSpec>,
    /// The dataset as the acceleration engine sees it, which says how the engine maps a
    /// source type it cannot store.
    acceleration_source: Arc<dyn AccelerationSource>,
    constraint_columns: Vec<String>,
    /// The provider the last refresh that evolved, or took, a new source schema read
    /// through: every later refresh reads the source through it rather than through the
    /// provider the dataset registered with, whose columns the table has outgrown. `None`
    /// until then.
    adopted: Arc<parking_lot::RwLock<Option<Arc<dyn TableProvider>>>>,
}

impl std::fmt::Debug for SourceSchemaEvolution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceSchemaEvolution")
            .field("source", &self.source)
            .field("dataset", &self.dataset.name)
            .field("constraint_columns", &self.constraint_columns)
            .finish_non_exhaustive()
    }
}

impl SourceSchemaEvolution {
    /// `source` builds a provider over the source as it is now; `dataset` carries the
    /// `on_schema_change` policy, `refresh_sql` and the metadata its providers have, and
    /// `acceleration_source` is the same dataset as the acceleration engine reads it;
    /// `constraint_columns` are the columns the classifier keeps at their type.
    #[must_use]
    pub fn new(
        source: Arc<dyn RefreshSource>,
        dataset: Arc<DatasetSpec>,
        acceleration_source: Arc<dyn AccelerationSource>,
        constraint_columns: Vec<String>,
    ) -> Self {
        Self {
            source,
            dataset,
            acceleration_source,
            constraint_columns,
            adopted: Arc::default(),
        }
    }

    /// The source schema refreshes read through once one took a new source schema, or
    /// `None` while they read through the provider the dataset registered with.
    pub(crate) fn adopted_schema(&self) -> Option<SchemaRef> {
        self.adopted
            .read()
            .as_ref()
            .map(|provider| provider.schema())
    }

    fn adopted_provider(&self) -> Option<Arc<dyn TableProvider>> {
        self.adopted.read().clone()
    }
}

impl RefreshTask {
    /// The provider a refresh reads the source through: the one a full refresh took for
    /// a new source schema, once one has, else the one the dataset registered with.
    pub(super) async fn source_provider(&self) -> Arc<dyn TableProvider> {
        match self
            .source_schema_evolution
            .as_ref()
            .and_then(SourceSchemaEvolution::adopted_provider)
        {
            Some(provider) => provider,
            None => self.federated.table_provider().await,
        }
    }

    /// The schema of [`Self::source_provider`], without waiting for a deferred provider.
    pub(super) fn source_schema(&self) -> SchemaRef {
        self.source_schema_evolution
            .as_ref()
            .and_then(SourceSchemaEvolution::adopted_schema)
            .unwrap_or_else(|| self.federated.schema())
    }

    /// [`Self::take_source_schema_change`], except for a one-off `refresh_sql` override,
    /// which reads the source as refreshes read it now.
    pub(super) async fn take_source_schema_change_unless_overridden(
        &self,
        refresh: &super::Refresh,
    ) {
        if refresh.override_sql_raw.is_none() {
            self.take_source_schema_change(refresh.sql.as_ref()).await;
        }
    }

    /// Before a full refresh reads, takes a source schema change the dataset's policy
    /// evolves: reads the source's schema again and, when it differs from the one the
    /// refresh reads through and the accelerated table takes it, widens the table in
    /// place when the change needs it, and makes the provider over the new schema the
    /// one [`Self::source_provider`] returns. Any other change, and a change the table
    /// could not be widened to, is left to the refresh to read as before; a later refresh
    /// tries again. `query` is the refresh SQL that refreshes read with now, which
    /// replaces the dataset's when it is changed while the dataset runs.
    async fn take_source_schema_change(&self, query: Option<&RefreshSQL>) {
        let Some(evolution) = &self.source_schema_evolution else {
            return;
        };
        // A table the engine cannot widen in place, such as one kept in partition
        // tables, keeps reading as before.
        let Some(store) =
            data_accelerator_api::find_engine_store(self.accelerator.as_ref(), LayerWalk::Write)
        else {
            return;
        };
        // The refresh also writes the accelerations that follow this one (`localpod:`
        // children), which keep the schema they were built with until they reload.
        if !self.sink.read().await.synchronized_tables().is_empty() {
            return;
        }
        let current = match evolution.source.read_provider().await {
            Ok(provider) => table_provider_with_spicepod_metadata(
                provider,
                &evolution.dataset.metadata,
                &evolution.dataset.columns,
            ),
            // The refresh reads as before and reports the source's error itself.
            Err(e) => {
                tracing::debug!(
                    "Could not read the source schema of dataset {} again, so the refresh reads as before: {e}",
                    self.dataset_name
                );
                return;
            }
        };
        let context = EvolutionContext {
            constraint_columns: &evolution.constraint_columns,
        };
        let reading = self.source_provider().await;
        if matches!(
            classify(&reading.schema(), &current.schema(), &context),
            SchemaEvolution::Identical
        ) {
            return;
        }

        let loaded_schema = match query.map(RefreshSQL::to_sql) {
            Some(sql) => {
                match refresh_sql::parse_refresh_sql(
                    self.dataset_name.clone(),
                    &sql,
                    current.schema(),
                ) {
                    Ok((_, schema)) => schema,
                    // The refresh reads as before and reports it.
                    Err(_) => return,
                }
            }
            None => current.schema(),
        };
        let stored = store.table_schema();
        let incoming = in_stored_types(&stored, &loaded_schema, self.engine_type_rewrites);
        match classify(&stored, &incoming, &context) {
            SchemaEvolution::Identical => {}
            SchemaEvolution::Widening(plan)
                if evolution_allowed(evolution.dataset.on_schema_change, &plan) =>
            {
                let change = plan.describe();
                let evolved = {
                    let _write = self.accelerator_write_mutex.lock().await;
                    store
                        .evolve_schema(&plan, evolution.acceleration_source.as_ref())
                        .await
                };
                if let Err(e) = evolved {
                    let dataset = self.dataset_name.to_string();
                    if schema_evolution_first_warn(format!("{dataset}|refresh|{change}")) {
                        tracing::warn!(
                            dataset = %dataset,
                            "{}",
                            evolution_failed_warning(&dataset, &change, &e.to_string())
                        );
                    }
                    return;
                }
                tracing::info!(
                    dataset = %self.dataset_name,
                    "Dataset '{}' evolved its accelerated table to its source's new schema during refresh: {change}",
                    self.dataset_name
                );
            }
            SchemaEvolution::Widening(_) | SchemaEvolution::Incompatible { .. } => return,
        }
        *evolution.adopted.write() = Some(current);
    }
}

/// The warning for a source schema change a full refresh could not widen the accelerated
/// table to.
fn evolution_failed_warning(dataset: &str, change: &str, cause: &str) -> String {
    let cause = cause.trim_end().trim_end_matches('.');
    format!(
        "Dataset '{dataset}': failed to apply widening schema evolution during refresh ({change}), so refreshes keep loading the columns the dataset has, and each full refresh tries the change again. Cause: {cause}. See: https://spiceai.org/docs/features/data-acceleration"
    )
}

/// `incoming` with each column the table stores as the engine's rewrite of its type
/// (a table created when the engine kept only microsecond timestamps, say) given the
/// stored type, so the engine's own rewrite is not taken for a change of the source.
fn in_stored_types(stored: &Schema, incoming: &Schema, rules: TypeRewriteRules) -> Schema {
    let fields: Vec<_> = incoming
        .fields()
        .iter()
        .map(|field| match stored.field_with_name(field.name()) {
            Ok(stored_field)
                if stored_field.data_type() != field.data_type()
                    && rewrite_data_type(field.data_type(), rules) == *stored_field.data_type() =>
            {
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(stored_field.data_type().clone()),
                )
            }
            _ => Arc::clone(field),
        })
        .collect();
    Schema::new_with_metadata(fields, incoming.metadata().clone())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

    use super::{evolution_failed_warning, in_stored_types};

    #[test]
    fn the_warning_names_the_dataset_the_change_the_consequence_and_the_cause() {
        // The cause as Cayenne reports a column type it cannot store, ending in a period.
        let cause = "Execution error: Unsupported data type(s) in schema: 'iv' (type: Interval(MonthDayNano)). By default, unsupported types cause an error. To convert top-level unsupported columns to strings, set 'unsupported_type_action: string'; nested unsupported types must be removed or rewritten to preserve data correctness.";
        assert_eq!(
            evolution_failed_warning("t", "1 added column (iv)", cause),
            "Dataset 't': failed to apply widening schema evolution during refresh (1 added column (iv)), so refreshes keep loading the columns the dataset has, and each full refresh tries the change again. Cause: Execution error: Unsupported data type(s) in schema: 'iv' (type: Interval(MonthDayNano)). By default, unsupported types cause an error. To convert top-level unsupported columns to strings, set 'unsupported_type_action: string'; nested unsupported types must be removed or rewritten to preserve data correctness. See: https://spiceai.org/docs/features/data-acceleration"
        );
    }

    /// A table created when the engine kept only microsecond timestamps stores one for a
    /// nanosecond source column: that is the engine's own rewrite, not a change of the
    /// source, so it must not make every later change look incompatible.
    #[test]
    fn a_column_stored_as_the_engines_rewrite_of_its_type_takes_the_stored_type() {
        let ts = |unit| DataType::Timestamp(unit, Some(Arc::from("UTC")));
        let stored = Schema::new(vec![
            Field::new("at", ts(TimeUnit::Microsecond), true),
            Field::new("v", DataType::Int32, true),
        ]);
        let incoming = Schema::new(vec![
            Field::new("at", ts(TimeUnit::Nanosecond), true),
            Field::new("v", DataType::Int64, true),
            Field::new("extra", DataType::Utf8, true),
        ]);
        let rules = cayenne::CAYENNE_TYPE_REWRITE_RULES;

        let compared = in_stored_types(&stored, &incoming, rules);

        assert_eq!(
            compared,
            Schema::new(vec![
                Field::new("at", ts(TimeUnit::Microsecond), true),
                Field::new("v", DataType::Int64, true),
                Field::new("extra", DataType::Utf8, true),
            ])
        );
        // Without the engine's rules, the source type stays.
        assert_eq!(in_stored_types(&stored, &incoming, &[]), incoming);
    }
}
