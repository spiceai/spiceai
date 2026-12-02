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

//! Integration tests for the generated slot a dataset used before its slot was
//! named for its state location (`postgres_replication::previous_slot`).
//!
//! These talk to a real Postgres with `wal_level=logical`: dropping an inactive
//! slot, a missing one and a consumed one, and starting a replication stream to
//! show the previous slot is gone once the location-scoped slot is in place.

use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_components::cdc::{AccelerationContents, ChangesStream};
use data_components::postgres_replication::{
    NoopAppliedLsnStore, PgOutputFormat, PreviousSlotDrop, ReplicationMetricsCollector,
    ReplicationParams, ReplicationStreamInput, SchemaEvolutionPolicy, config, drop_previous_slot,
    start_replication_stream,
};
use secrecy::SecretString;
use tokio_postgres::NoTls;

use super::replication::wait_for_ready;
use crate::init_tracing;
use crate::postgres::common;

fn dataset_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn params_for(port: u16, slot_name: &str, publication_name: &str) -> ReplicationParams {
    ReplicationParams {
        host: "localhost".into(),
        port,
        user: "postgres".into(),
        password: SecretString::from(common::PG_PASSWORD.to_string()),
        database: "postgres".into(),
        sslmode: config::SslMode::Disable,
        sslrootcert: None,
        slot_name: slot_name.into(),
        publication_name: publication_name.into(),
        initial_snapshot: true,
        snapshot_on_resume: false,
        ephemeral_accelerator: false,
        acceleration: AccelerationContents::Unknown,
        status_interval: Duration::from_secs(1),
        bootstrap_batch_size: 8192,
        shared: false,
        member_channel_capacity:
            data_components::postgres_replication::shared::DEFAULT_MEMBER_CHANNEL_CAPACITY,
        pg_output_format: PgOutputFormat::Binary,
        unclaimed_reservation_grace:
            data_components::postgres_replication::shared::DEFAULT_UNCLAIMED_RESERVATION_GRACE,
        watermark_flush_interval:
            data_components::postgres_replication::shared::DEFAULT_WATERMARK_FLUSH_INTERVAL,
        ready_lag: Duration::from_secs(2),
        previous_slot: None,
    }
}

async fn connect(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("localhost")
        .port(port)
        .user("postgres")
        .password(common::PG_PASSWORD)
        .dbname("postgres");
    let (client, connection) = cfg.connect(NoTls).await?;
    tokio::spawn(async move {
        let _: Result<(), tokio_postgres::Error> = connection.await;
    });
    Ok(client)
}

async fn create_logical_slot(
    client: &tokio_postgres::Client,
    slot: &str,
) -> Result<(), anyhow::Error> {
    client
        .execute(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
            &[&slot],
        )
        .await?;
    Ok(())
}

async fn slot_exists(client: &tokio_postgres::Client, slot: &str) -> Result<bool, anyhow::Error> {
    Ok(client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)",
            &[&slot],
        )
        .await?
        .get(0))
}

async fn seed_repl_users(source: &tokio_postgres::Client) -> Result<(), anyhow::Error> {
    source
        .batch_execute(
            "CREATE TABLE IF NOT EXISTS public.repl_users (id int PRIMARY KEY, name text);
             TRUNCATE public.repl_users;
             INSERT INTO public.repl_users VALUES (1, 'Alice');",
        )
        .await?;
    Ok(())
}

/// Start streaming `public.repl_users` through `live`, with `previous` as the
/// previous slot, and wait until it is ready.
async fn stream_with_previous_slot(
    port: u16,
    live: &str,
    publication: &str,
    previous: Option<&str>,
) -> Result<ChangesStream, anyhow::Error> {
    let mut params = params_for(port, live, publication);
    params.previous_slot = previous.map(str::to_string);
    let mut stream = start_replication_stream(ReplicationStreamInput {
        dataset_name: "repl_users".into(),
        params,
        schema: dataset_schema(),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: "repl_users".into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::Block,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    });
    wait_for_ready(&mut stream, "stream ready")
        .await?
        .commit()
        .await?;
    Ok(stream)
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_removes_an_inactive_slot() -> Result<(), anyhow::Error> {
    const PREVIOUS: &str = "spice_itest_previous_inactive";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let client = connect(container.host_port(5432)?).await?;
    create_logical_slot(&client, PREVIOUS).await?;

    assert_eq!(
        drop_previous_slot(&client, PREVIOUS).await,
        PreviousSlotDrop::Dropped
    );
    assert!(
        !slot_exists(&client, PREVIOUS).await?,
        "the inactive previous slot must be gone from the source"
    );
    assert_eq!(
        drop_previous_slot(&client, PREVIOUS).await,
        PreviousSlotDrop::Absent,
        "dropping it again finds nothing"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_is_absent_when_the_slot_does_not_exist() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let client = connect(container.host_port(5432)?).await?;
    assert_eq!(
        drop_previous_slot(&client, "spice_itest_previous_missing").await,
        PreviousSlotDrop::Absent
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_leaves_a_consumed_slot_in_place() -> Result<(), anyhow::Error> {
    const LIVE: &str = "spice_itest_previous_live";
    const PUBLICATION: &str = "spice_itest_previous_live_pub";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = connect(port).await?;
    seed_repl_users(&source).await?;

    let _stream = stream_with_previous_slot(port, LIVE, PUBLICATION, None).await?;

    assert_eq!(
        drop_previous_slot(&source, LIVE).await,
        PreviousSlotDrop::Active,
        "a slot a consumer holds is never dropped"
    );
    assert!(slot_exists(&source, LIVE).await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn attaching_drops_the_previous_slot_once_the_location_slot_is_in_place()
-> Result<(), anyhow::Error> {
    const PREVIOUS: &str = "spice_itest_previous_upgraded";
    const LIVE: &str = "spice_itest_previous_upgraded_live";
    const PUBLICATION: &str = "spice_itest_previous_upgraded_pub";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = connect(port).await?;
    seed_repl_users(&source).await?;
    create_logical_slot(&source, PREVIOUS).await?;

    let _stream = stream_with_previous_slot(port, LIVE, PUBLICATION, Some(PREVIOUS)).await?;

    assert!(
        !slot_exists(&source, PREVIOUS).await?,
        "attaching must drop the inactive previous slot"
    );
    assert!(
        slot_exists(&source, LIVE).await?,
        "the location-scoped slot stays"
    );
    Ok(())
}
