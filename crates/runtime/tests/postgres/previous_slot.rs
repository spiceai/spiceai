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
//! These talk to a real Postgres with `wal_level=logical`: they look up an
//! inactive slot, a missing one, a consumed one and an invalidated one, and
//! start a replication stream to show the retained-WAL gauge follows the
//! source's WAL while the slot is inactive and clears once it is dropped.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_components::cdc::{AccelerationContents, ChangesStream};
use data_components::postgres_replication::{
    NoopAppliedLsnStore, PgOutputFormat, PreviousSlot, PreviousSlotLookup, ReplicationMetrics,
    ReplicationMetricsCollector, ReplicationParams, ReplicationStreamInput, SchemaEvolutionPolicy,
    config, inactive_slot_warning, lookup_previous_slot, start_replication_stream,
};
use secrecy::SecretString;
use tokio_postgres::NoTls;

use super::replication::{next_change_envelope, wait_for_ready};
use crate::init_tracing;
use crate::postgres::common;

/// `server_version_num` for `PostgreSQL` 17.0, the first with `inactive_since`.
const PG_17: i32 = 170_000;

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

async fn server_version_num(client: &tokio_postgres::Client) -> Result<i32, anyhow::Error> {
    Ok(client
        .query_one("SELECT current_setting('server_version_num')::int4", &[])
        .await?
        .get(0))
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

/// The source's own answer for what `slot` retains, independent of Spice.
async fn retained_wal_on_source(
    client: &tokio_postgres::Client,
    slot: &str,
) -> Result<u64, anyhow::Error> {
    let bytes: i64 = client
        .query_one(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint \
               FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?
        .get(0);
    Ok(u64::try_from(bytes)?)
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
/// previous slot re-checked every second, and wait until it is ready.
async fn stream_with_previous_slot(
    port: u16,
    live: &str,
    publication: &str,
    previous: Option<&str>,
    collector: &Arc<ReplicationMetricsCollector>,
) -> Result<ChangesStream, anyhow::Error> {
    let mut params = params_for(port, live, publication);
    params.previous_slot = previous.map(|slot_name| PreviousSlot {
        slot_name: slot_name.to_string(),
        recheck_interval: Duration::from_secs(1),
    });
    let mut stream = start_replication_stream(ReplicationStreamInput {
        dataset_name: "repl_users".into(),
        params,
        schema: dataset_schema(),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: "repl_users".into(),
        metrics: Arc::clone(collector),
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
async fn lookup_reports_an_inactive_slot_and_the_wal_it_retains() -> Result<(), anyhow::Error> {
    const PREVIOUS: &str = "spice_itest_previous_inactive";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let client = connect(container.host_port(5432)?).await?;
    let version = server_version_num(&client).await?;

    create_logical_slot(&client, PREVIOUS).await?;
    client
        .batch_execute(
            "CREATE TABLE public.previous_wal (id int PRIMARY KEY);
             INSERT INTO public.previous_wal SELECT generate_series(1, 1000);",
        )
        .await?;

    let PreviousSlotLookup::Inactive(slot) = lookup_previous_slot(&client, PREVIOUS, version).await
    else {
        anyhow::bail!("expected an inactive slot on server_version_num {version}");
    };
    let on_source = retained_wal_on_source(&client, PREVIOUS).await?;
    assert!(
        slot.retained_wal_bytes() > 0 && slot.retained_wal_bytes() <= on_source,
        "retained WAL {} must be positive and at most the source's later answer {on_source}",
        slot.retained_wal_bytes()
    );
    // `inactive_since` is PostgreSQL 17+; earlier servers record no age.
    assert_eq!(
        slot.inactive_for_seconds.is_some(),
        version >= PG_17,
        "server_version_num {version}: {slot:?}"
    );
    assert_eq!(
        slot.max_slot_wal_keep_bytes, None,
        "the image leaves max_slot_wal_keep_size at -1"
    );
    let message = inactive_slot_warning("orders", PREVIOUS, &slot, None);
    assert!(
        message.starts_with(
            "Dataset 'orders': replication slot `spice_itest_previous_inactive` is inactive and retains "
        ),
        "{message}"
    );
    // On PostgreSQL 17+ a positive inactivity age adds ` (inactive for …)`
    // between "on the source" and the comma, so check the parts either side.
    assert!(message.contains("of WAL on the source"), "{message}");
    assert!(
        message.contains(
            ", and that grows until the slot is dropped. It is the slot this dataset used before its slot was named for its state location"
        ),
        "{message}"
    );
    if version < PG_17 {
        assert!(!message.contains("(inactive for "), "{message}");
    }
    assert!(
        message.contains("run `SELECT pg_drop_replication_slot('spice_itest_previous_inactive')`"),
        "{message}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_is_absent_when_the_slot_does_not_exist() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let client = connect(container.host_port(5432)?).await?;
    let version = server_version_num(&client).await?;
    assert_eq!(
        lookup_previous_slot(&client, "spice_itest_previous_missing", version).await,
        PreviousSlotLookup::Absent
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_does_not_report_a_consumed_slot() -> Result<(), anyhow::Error> {
    const LIVE: &str = "spice_itest_previous_live";
    const PUBLICATION: &str = "spice_itest_previous_live_pub";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = connect(port).await?;
    seed_repl_users(&source).await?;
    let version = server_version_num(&source).await?;

    let collector = ReplicationMetricsCollector::new();
    let _stream = stream_with_previous_slot(port, LIVE, PUBLICATION, None, &collector).await?;

    assert_eq!(
        lookup_previous_slot(&source, LIVE, version).await,
        PreviousSlotLookup::Active,
        "a consumed slot is not left behind"
    );
    assert_eq!(
        ReplicationMetrics::new(collector).inactive_slot_retained_wal_bytes(),
        None,
        "a dataset without a previous slot publishes no series"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn lookup_treats_an_invalidated_slot_as_retaining_no_wal() -> Result<(), anyhow::Error> {
    const PREVIOUS: &str = "spice_itest_previous_invalidated";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let client = connect(container.host_port(5432)?).await?;
    let version = server_version_num(&client).await?;
    // `ALTER SYSTEM` cannot run in the implicit transaction of a multi-statement
    // batch, so each statement is sent on its own.
    client
        .batch_execute("ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'")
        .await?;
    client.batch_execute("SELECT pg_reload_conf()").await?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let setting: String = client
            .query_one("SHOW max_slot_wal_keep_size", &[])
            .await?
            .get(0);
        if setting == "1MB" {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "max_slot_wal_keep_size is still {setting} after the reload"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    client
        .batch_execute("CREATE TABLE public.previous_wal (id bigint, pad text)")
        .await?;
    create_logical_slot(&client, PREVIOUS).await?;

    let PreviousSlotLookup::Inactive(slot) = lookup_previous_slot(&client, PREVIOUS, version).await
    else {
        anyhow::bail!("expected an inactive slot before it is invalidated");
    };
    assert_eq!(
        slot.max_slot_wal_keep_bytes,
        Some(1024 * 1024),
        "the server's cap is read with the slot"
    );

    // Write past the cap until a checkpoint invalidates the slot.
    let deadline = Instant::now() + Duration::from_mins(2);
    loop {
        for statement in [
            "INSERT INTO public.previous_wal SELECT g, repeat('x', 200) FROM generate_series(1, 20000) g",
            "SELECT pg_switch_wal()",
            "CHECKPOINT",
        ] {
            client.batch_execute(statement).await?;
        }
        let wal_status: Option<String> = client
            .query_one(
                "SELECT wal_status FROM pg_replication_slots WHERE slot_name = $1",
                &[&PREVIOUS],
            )
            .await?
            .get(0);
        if wal_status.as_deref() == Some("lost") {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "the slot was not invalidated; wal_status = {wal_status:?}"
        );
    }

    assert_eq!(
        lookup_previous_slot(&client, PREVIOUS, version).await,
        PreviousSlotLookup::RetainsNoWal,
        "an invalidated slot retains no WAL"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_retained_wal_gauge_follows_the_source_while_the_slot_is_inactive()
-> Result<(), anyhow::Error> {
    const PREVIOUS: &str = "spice_itest_previous_grows";
    const LIVE: &str = "spice_itest_previous_grows_live";
    const PUBLICATION: &str = "spice_itest_previous_grows_pub";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = connect(port).await?;
    seed_repl_users(&source).await?;
    create_logical_slot(&source, PREVIOUS).await?;

    let collector = ReplicationMetricsCollector::new();
    let mut stream =
        stream_with_previous_slot(port, LIVE, PUBLICATION, Some(PREVIOUS), &collector).await?;
    let view = ReplicationMetrics::new(Arc::clone(&collector));
    let Some((slot, at_attach)) = view.inactive_slot_retained_wal_bytes() else {
        anyhow::bail!("an inactive previous slot must publish its retained WAL at attach");
    };
    assert_eq!(slot, PREVIOUS);
    assert!(at_attach > 0, "retained WAL at attach was {at_attach}");

    // Each write moves the server's WAL end, which reaches Spice with the
    // change; the gauge must follow it without a restart.
    let deadline = Instant::now() + Duration::from_mins(1);
    let mut id = 100;
    let grown = loop {
        id += 1;
        source
            .execute(
                "INSERT INTO public.repl_users VALUES ($1, repeat('w', 2000))",
                &[&id],
            )
            .await?;
        next_change_envelope(&mut stream, "a change after attach")
            .await?
            .commit()
            .await?;
        if let Some((_, bytes)) = view.inactive_slot_retained_wal_bytes()
            && bytes > at_attach
        {
            break bytes;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "the retained-WAL gauge stayed at {:?} (at attach: {at_attach}) while the source wrote WAL",
            view.inactive_slot_retained_wal_bytes()
        );
    };
    let on_source = retained_wal_on_source(&source, PREVIOUS).await?;
    assert!(
        grown <= on_source,
        "the gauge ({grown}) cannot exceed what the source reports afterwards ({on_source})"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_retained_wal_gauge_clears_once_the_slot_is_dropped() -> Result<(), anyhow::Error> {
    const PREVIOUS: &str = "spice_itest_previous_dropped";
    const LIVE: &str = "spice_itest_previous_dropped_live";
    const PUBLICATION: &str = "spice_itest_previous_dropped_pub";
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = connect(port).await?;
    seed_repl_users(&source).await?;
    create_logical_slot(&source, PREVIOUS).await?;

    let collector = ReplicationMetricsCollector::new();
    let _stream =
        stream_with_previous_slot(port, LIVE, PUBLICATION, Some(PREVIOUS), &collector).await?;
    let view = ReplicationMetrics::new(Arc::clone(&collector));
    assert!(
        view.inactive_slot_retained_wal_bytes().is_some(),
        "an inactive previous slot must publish its retained WAL at attach"
    );

    source
        .execute("SELECT pg_drop_replication_slot($1)", &[&PREVIOUS])
        .await?;
    // The re-check runs every second here; allow several.
    let deadline = Instant::now() + Duration::from_secs(20);
    while let Some(still) = view.inactive_slot_retained_wal_bytes() {
        anyhow::ensure!(
            Instant::now() < deadline,
            "the gauge still reports {still:?} after the slot was dropped"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}
