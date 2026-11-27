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

use std::{any::Any, sync::Arc};

use async_trait::async_trait;
use data_components::arrow::ArrowFactory;
use datafusion::{
    catalog::TableProviderFactory,
    common::Constraints,
    datasource::TableProvider,
    error::DataFusionError,
    execution::runtime_env::RuntimeEnv,
    logical_expr::{CreateExternalTable, TableProviderFilterPushDown},
    prelude::Expr,
    scalar::ScalarValue,
};
use runtime_table_partition::{
    Partition,
    creator::{CreatePartitionSnafu, Error as CreatorError, PartitionCreator},
    expression::PartitionedBy,
    provider::PartitionTableProvider,
};
use snafu::prelude::*;

use crate::{
    component::dataset::acceleration::{Engine, RefreshMode},
    parameters::ParameterSpec,
};

use super::{AccelerationSource, DataAccelerator};
use runtime_acceleration::sidecar::{AcceleratorSidecar, OpenOption, unsupported_sidecar};
use runtime_checkpoint_api::CheckpointError;

#[derive(Debug)]
pub(crate) struct ArrowPartitionCreator {
    cmd: CreateExternalTable,
    arrow_factory: ArrowFactory,
    partition_by: Vec<PartitionedBy>,
}

impl ArrowPartitionCreator {
    pub(crate) fn new(cmd: CreateExternalTable, partition_by: Vec<PartitionedBy>) -> Self {
        Self {
            cmd,
            arrow_factory: ArrowFactory::new(),
            partition_by,
        }
    }
}

#[async_trait]
impl PartitionCreator for ArrowPartitionCreator {
    async fn validate_mutation(
        &self,
        _filters: &[datafusion::prelude::Expr],
        _assignments: &[(String, datafusion::prelude::Expr)],
    ) -> Result<(), datafusion::error::DataFusionError> {
        Ok(())
    }

    async fn create_partition(
        &self,
        partition_values: Vec<ScalarValue>,
    ) -> Result<Partition, CreatorError> {
        if partition_values.is_empty() {
            return Err(CreatorError::CreatePartition {
                source: "At least one partition value is required".into(),
            });
        }

        if partition_values.len() != self.partition_by.len() {
            return Err(CreatorError::CreatePartition {
                source: format!(
                    "Expected {} partition values but got {}",
                    self.partition_by.len(),
                    partition_values.len()
                )
                .into(),
            });
        }

        let ctx = util::session_state::session_context();
        let table_provider =
            TableProviderFactory::create(&self.arrow_factory, &ctx.state(), &self.cmd)
                .await
                .boxed()
                .context(CreatePartitionSnafu)?;

        Ok(Partition {
            partition_values,
            table_provider,
        })
    }

    async fn infer_existing_partitions(&self) -> Result<Vec<Partition>, CreatorError> {
        // Arrow is purely in-memory — no prior state to recover
        Ok(vec![])
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>, DataFusionError> {
        Ok(filters
            .iter()
            .map(|_| TableProviderFilterPushDown::Inexact)
            .collect())
    }
}

pub(crate) struct PartitionedArrowAccelerator;

impl PartitionedArrowAccelerator {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Default for PartitionedArrowAccelerator {
    fn default() -> Self {
        Self::new()
    }
}

const PARAMETERS: &[ParameterSpec] = &[
    ParameterSpec::runtime("file_watcher"),
    ParameterSpec::component("sort_columns")
        .description("Comma-separated list of columns to sort data by during inserts (e.g., 'timestamp,user_id')."),
];

#[async_trait]
impl DataAccelerator for PartitionedArrowAccelerator {
    fn partitions_on_executor(
        &self,
        _source: &dyn data_accelerator_api::AccelerationSource,
    ) -> bool {
        false
    }

    async fn hold_partitions(
        &self,
        _source: &dyn data_accelerator_api::AccelerationSource,
        _partitions: &[datafusion::prelude::Expr],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }

    async fn writer_role(
        &self,
        _source: &dyn data_accelerator_api::AccelerationSource,
    ) -> Option<data_accelerator_api::WriterRole> {
        // Only this instance writes this engine's accelerations.
        None
    }

    async fn shared_location_id(
        &self,
        _source: &dyn AccelerationSource,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }

    // No other instance writes these accelerations.
    async fn release_writer_leases(&self) {}

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &'static str {
        "partitioned_arrow"
    }

    async fn create_external_table(
        &self,
        mut cmd: CreateExternalTable,
        source: Option<&dyn AccelerationSource>,
        partition_by: Vec<PartitionedBy>,
        _runtime_env: Option<Arc<RuntimeEnv>>,
    ) -> Result<Arc<dyn TableProvider>, Box<dyn std::error::Error + Send + Sync>> {
        ensure!(
            !partition_by.is_empty(),
            super::InvalidConfigurationSnafu {
                msg: "PartitionedArrow accelerator requires non-empty `partition_by`".to_string()
            }
        );

        let acceleration = source.as_ref().and_then(|s| s.acceleration());
        let is_caching_mode = acceleration.is_some_and(|acceleration| {
            matches!(acceleration.refresh_mode, Some(RefreshMode::Caching))
        });

        if let Some(acceleration) = acceleration {
            if let Some(sort_cols_str) = acceleration.params.get("sort_columns") {
                cmd.options
                    .insert("sort_columns".to_string(), sort_cols_str.clone());
            }
            // Caching mode uses InsertOp::Replace to overwrite the entire table. Strip primary
            // key constraints so repeated cache refreshes do not fail uniqueness validation while
            // replacing existing rows.
            if is_caching_mode {
                cmd.constraints = Constraints::new_unverified(vec![]);
            }
        }

        super::arrow::warn_if_unique_index(source);
        super::arrow::enable_hash_index_for_primary_key_or_indexes(&mut cmd);

        let schema = Arc::new(cmd.schema.as_arrow().clone());
        let creator = Arc::new(ArrowPartitionCreator::new(cmd, partition_by.clone()));
        let table_provider =
            Arc::new(PartitionTableProvider::new(creator, partition_by, schema).await?);

        Ok(table_provider as Arc<dyn TableProvider>)
    }

    async fn sidecar(
        &self,
        _source: &dyn AccelerationSource,
        _open_option: OpenOption,
    ) -> Result<Arc<dyn AcceleratorSidecar>, CheckpointError> {
        // In-memory: there is no database to keep sidecar tables in, and nothing would
        // survive a restart if there were.
        Err(unsupported_sidecar("partitioned_arrow", "sidecar"))
    }

    fn prefix(&self) -> &'static str {
        "arrow"
    }

    fn parameters(&self) -> &'static [ParameterSpec] {
        PARAMETERS
    }
}

data_accelerator_api::register_data_accelerator!(
    Engine::PartitionedArrow,
    PartitionedArrowAccelerator
);
