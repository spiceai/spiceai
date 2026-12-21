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

//! What a dataset registering against a stored acceleration does with each schema the
//! source reports: a real federated table, over a checkpoint and a source each test
//! sets up.

use std::sync::Arc;
use std::time::SystemTime;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_tools::type_mapping::RetypedColumn;
use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::empty::EmptyTable;
use runtime_acceleration::dataset_checkpoint::DatasetCheckpointer;
use runtime_component::dataset::acceleration::RefreshMode;
use runtime_component::dataset::{DatasetSpec, OnSchemaChange};
use tokio_util::sync::CancellationToken;

use super::FederatedTable;
use super::retyping::{ReloadRefused, StoredAcceleration};
use crate::refresh_source::{RefreshSource, RefreshSourceError};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug)]
struct StoredCheckpoint {
    schema: SchemaRef,
    revision: Option<u32>,
}

#[async_trait]
impl DatasetCheckpointer for StoredCheckpoint {
    async fn exists(&self) -> bool {
        true
    }
    async fn checkpoint(&self, _: &SchemaRef, _: Option<&str>) -> Result<(), BoxError> {
        Ok(())
    }
    async fn get_schema(&self) -> Result<Option<SchemaRef>, BoxError> {
        Ok(Some(Arc::clone(&self.schema)))
    }
    async fn get_type_mapping_revision(&self) -> Result<Option<u32>, BoxError> {
        Ok(self.revision)
    }
    async fn last_checkpoint_time(&self) -> Result<Option<SystemTime>, BoxError> {
        Ok(None)
    }
    async fn get_refresh_sql(&self) -> Result<Option<String>, BoxError> {
        Ok(None)
    }
    async fn set_schema(&self, _: &SchemaRef) -> Result<(), BoxError> {
        Ok(())
    }
    async fn record_schema(&self, _: &SchemaRef) -> Result<(), BoxError> {
        Ok(())
    }
    async fn delete(&self) -> Result<(), BoxError> {
        Ok(())
    }
}

/// A source whose table has `schema`, which says it reads `retyped` as another type than
/// earlier builds did.
#[derive(Debug)]
struct Source {
    schema: SchemaRef,
    checkpoint: Arc<StoredCheckpoint>,
    retyped: Vec<RetypedColumn>,
}

#[async_trait]
impl RefreshSource for Source {
    fn resolve_refresh_mode(&self, requested: Option<RefreshMode>) -> RefreshMode {
        requested.unwrap_or(RefreshMode::Full)
    }
    async fn read_provider(&self) -> Result<Arc<dyn TableProvider>, RefreshSourceError> {
        Ok(Arc::new(EmptyTable::new(Arc::clone(&self.schema))))
    }
    async fn checkpointer(&self) -> Option<Arc<dyn DatasetCheckpointer>> {
        Some(Arc::clone(&self.checkpoint) as Arc<dyn DatasetCheckpointer>)
    }
    async fn retyped_columns(&self) -> Result<Vec<RetypedColumn>, RefreshSourceError> {
        Ok(self.retyped.clone())
    }
}

fn ts(zone: Option<&str>) -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into))
}

fn one_column(data_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("c", data_type, true),
    ]))
}

/// The ODBC connector's own change: a PostgreSQL timestamptz read without a zone before.
fn timestamptz_retyped() -> Vec<RetypedColumn> {
    vec![RetypedColumn {
        column: "c".to_string(),
        source_type: "PostgreSQL timestamptz".to_string(),
        previous: ts(None),
        revision: 1,
    }]
}

/// The ODBC connector's own change: a PostgreSQL double precision read as a Float32 before.
fn double_retyped() -> Vec<RetypedColumn> {
    vec![RetypedColumn {
        column: "c".to_string(),
        source_type: "PostgreSQL double precision".to_string(),
        previous: DataType::Float32,
        revision: 1,
    }]
}

const FULL_REFRESH: StoredAcceleration = StoredAcceleration {
    engine_type_rewrites: &[],
    widens_in_place: true,
    reload_refused: None,
};

const APPEND: StoredAcceleration = StoredAcceleration {
    engine_type_rewrites: &[],
    widens_in_place: true,
    reload_refused: Some(ReloadRefused::Append),
};

/// What registration does: `Registered` with the source's schema, or `Held` on the
/// stored one.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Registered,
    Held,
}

async fn register(
    policy: OnSchemaChange,
    stored: SchemaRef,
    revision: Option<u32>,
    source: SchemaRef,
    retyped: Vec<RetypedColumn>,
    acceleration: StoredAcceleration,
) -> Outcome {
    let mut dataset = DatasetSpec::new("odbc:t", TableReference::bare("t"));
    dataset.on_schema_change = policy;
    let shutdown = CancellationToken::new();
    let table = FederatedTable::new(
        Arc::new(dataset),
        Arc::new(EmptyTable::new(Arc::clone(&source))),
        Arc::new(Source {
            schema: Arc::clone(&source),
            checkpoint: Arc::new(StoredCheckpoint {
                schema: Arc::clone(&stored),
                revision,
            }),
            retyped,
        }),
        shutdown.clone(),
        false,
        acceleration,
    )
    .await;
    shutdown.cancel();
    match table {
        FederatedTable::Immediate(provider) => {
            assert_eq!(
                provider.schema(),
                source,
                "an immediate table serves the source"
            );
            Outcome::Registered
        }
        FederatedTable::Deferred(_) => {
            assert!(
                table.holds_schema_change(),
                "a held table has reached its source"
            );
            assert_eq!(
                table.schema(),
                stored,
                "a held table serves the stored schema"
            );
            Outcome::Held
        }
    }
}

/// Under `block`, a zone's name is no schema change: a stored `UTC` and a source's
/// `+00:00` name the same instants, and a stored `Etc/UTC` against a source's
/// `Asia/Seoul` stores instants all the same, so the comparison that holds a dataset
/// whose timestamps gained or lost a zone does not hold these. (The other policies
/// classify a change of zone as they always have.)
#[tokio::test]
async fn a_zone_named_otherwise_registers_under_block() {
    for (stored, source) in [
        (Some("UTC"), Some("+00:00")),
        (Some("+00:00"), Some("UTC")),
        (Some("Etc/UTC"), Some("Asia/Seoul")),
    ] {
        assert_eq!(
            register(
                OnSchemaChange::Block,
                one_column(ts(stored)),
                None,
                one_column(ts(source)),
                Vec::new(),
                FULL_REFRESH,
            )
            .await,
            Outcome::Registered,
            "{stored:?} stored, {source:?} at the source"
        );
    }
}

/// A timestamp that gained a zone at the source is held under `block`, and so is the
/// same change from a source that says it read the column as another type, when the
/// stored type is not the one it read before.
#[tokio::test]
async fn a_zone_gained_at_the_source_is_held_under_block() {
    assert_eq!(
        register(
            OnSchemaChange::Block,
            one_column(ts(None)),
            None,
            one_column(ts(Some("UTC"))),
            Vec::new(),
            FULL_REFRESH,
        )
        .await,
        Outcome::Held
    );
    assert_eq!(
        register(
            OnSchemaChange::Block,
            one_column(DataType::Timestamp(TimeUnit::Millisecond, None)),
            None,
            one_column(ts(Some("UTC"))),
            timestamptz_retyped(),
            FULL_REFRESH,
        )
        .await,
        Outcome::Held,
        "a stored type the source never read the column as is the source's change"
    );
}

/// An acceleration stored before the revision existed takes Spice's own change: the
/// table registers with the new type, under `block` as under any policy.
#[tokio::test]
async fn an_acceleration_stored_before_the_revision_takes_spices_own_change() {
    for policy in [OnSchemaChange::Block, OnSchemaChange::SyncAllColumns] {
        for (stored, source, retyped) in [
            (ts(None), ts(Some("UTC")), timestamptz_retyped()),
            (DataType::Float32, DataType::Float64, double_retyped()),
        ] {
            assert_eq!(
                register(
                    policy,
                    one_column(stored.clone()),
                    None,
                    one_column(source.clone()),
                    retyped,
                    FULL_REFRESH,
                )
                .await,
                Outcome::Registered,
                "{policy}: {stored} stored, {source} read"
            );
        }
    }
}

/// An acceleration this build's revision already stored takes the difference as the
/// source's, and so does one a later build stored (a downgrade): it holds under `block`.
#[tokio::test]
async fn a_stored_revision_at_or_past_the_change_is_the_sources_change() {
    for revision in [Some(1), Some(2), Some(u32::MAX)] {
        assert_eq!(
            register(
                OnSchemaChange::Block,
                one_column(ts(None)),
                revision,
                one_column(ts(Some("UTC"))),
                timestamptz_retyped(),
                FULL_REFRESH,
            )
            .await,
            Outcome::Held,
            "revision {revision:?}"
        );
    }
    assert_eq!(
        register(
            OnSchemaChange::Block,
            one_column(ts(None)),
            Some(0),
            one_column(ts(Some("UTC"))),
            timestamptz_retyped(),
            FULL_REFRESH,
        )
        .await,
        Outcome::Registered,
        "a revision before the change's"
    );
}

/// An append acceleration widens a double in place, and holds a timestamp that gained a
/// zone, which no refresh loads again.
#[tokio::test]
async fn an_append_acceleration_widens_and_holds_what_it_cannot_load_again() {
    assert_eq!(
        register(
            OnSchemaChange::Block,
            one_column(DataType::Float32),
            None,
            one_column(DataType::Float64),
            double_retyped(),
            APPEND,
        )
        .await,
        Outcome::Registered
    );
    assert_eq!(
        register(
            OnSchemaChange::Block,
            one_column(ts(None)),
            None,
            one_column(ts(Some("UTC"))),
            timestamptz_retyped(),
            APPEND,
        )
        .await,
        Outcome::Held
    );
}

/// Spice's own change, with another change at the source beside it, is the source's
/// change: the dataset's policy decides, and `block` holds it.
#[tokio::test]
async fn spices_own_change_beside_the_sources_is_held_under_block() {
    let stored = one_column(ts(None));
    let source = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("c", ts(Some("UTC")), true),
    ]));
    assert_eq!(
        register(
            OnSchemaChange::Block,
            stored,
            None,
            source,
            timestamptz_retyped(),
            FULL_REFRESH,
        )
        .await,
        Outcome::Held
    );
}
