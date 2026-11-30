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

#![allow(clippy::expect_used)]
//! Integration tests for postgres logical replication.
//!
//! These exercise the end-to-end data path:
//! - Start a Postgres container with `wal_level=logical`.
//! - Create a source table with a primary key.
//! - Kick off the replication stream via `data_components::postgres_replication`.
//! - Insert/update/delete rows and observe them arriving as `ChangeBatch`es.
//!
//! We deliberately skip the full `AcceleratedTable` refresh loop here — that
//! layer is covered by existing refresh tests with its own mocks. This focused
//! test proves the WAL→Arrow pipeline without the acceleration complexity.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use data_components::cdc::{AccelerationContents, ChangeEnvelope, ChangesStream};
use data_components::postgres_replication::{
    NoopAppliedLsnStore, PgOutputFormat, ReplicationMetricsCollector, ReplicationParams,
    ReplicationStreamInput, SchemaEvolutionPolicy, config, start_replication_stream,
};
use futures::StreamExt;
use secrecy::SecretString;
use tokio_postgres::{NoTls, error::SqlState};

use crate::init_tracing;
use crate::postgres::common;

fn dataset_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn big_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("blob", DataType::Utf8, true),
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

async fn setup_source_table(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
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
    client
        .simple_query(
            "CREATE TABLE IF NOT EXISTS public.repl_users (id int PRIMARY KEY, name text)",
        )
        .await?;
    client.simple_query("TRUNCATE public.repl_users").await?;
    client
        .simple_query("INSERT INTO public.repl_users VALUES (1, 'Alice'), (2, 'Bob')")
        .await?;
    Ok(client)
}

async fn setup_big_table(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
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
    client
        .simple_query("CREATE TABLE IF NOT EXISTS public.repl_big (id int PRIMARY KEY, blob text)")
        .await?;
    client.simple_query("TRUNCATE public.repl_big").await?;
    // Seed one small row so the bootstrap has content.
    client
        .simple_query("INSERT INTO public.repl_big VALUES (0, 'seed')")
        .await?;
    Ok(client)
}

fn num_rows(envelope: &ChangeEnvelope) -> usize {
    envelope
        .change_batch()
        .expect("built change batch")
        .record
        .num_rows()
}

/// Pull the next envelope, erroring with `context` if the stream stalls.
pub(super) async fn next_envelope(
    stream: &mut ChangesStream,
    context: &str,
) -> Result<ChangeEnvelope, anyhow::Error> {
    tokio::time::timeout(Duration::from_secs(30), stream.next())
        .await
        .map_err(|_| anyhow::anyhow!("timed out waiting for {context}"))?
        .ok_or_else(|| anyhow::anyhow!("stream ended waiting for {context}"))?
        .map_err(|e| anyhow::anyhow!("stream error waiting for {context}: {e}"))
}

/// Pull the next envelope that carries rows, committing and skipping any
/// zero-row idle heartbeats that interleave on the (now heartbeat-emitting)
/// live stream. Lag-based readiness emits a zero-row heartbeat on a caught-up
/// source, so a linear "the next envelope is my change" assertion is no longer
/// valid — real change batches always carry rows, heartbeats never do.
pub(super) async fn next_change_envelope(
    stream: &mut ChangesStream,
    context: &str,
) -> Result<ChangeEnvelope, anyhow::Error> {
    let deadline = std::time::Instant::now() + Duration::from_mins(1);
    loop {
        let envelope = next_envelope(stream, context).await?;
        if num_rows(&envelope) > 0 {
            return Ok(envelope);
        }
        // Zero-row heartbeat/boundary: commit (harmless no-op for a heartbeat,
        // advances the persisted position for the boundary) and keep going.
        envelope.commit().await?;
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "only idle heartbeats arrived while waiting for {context}"
        );
    }
}

/// Poll the stream until an envelope reports `is_dataset_ready`, committing
/// everything seen along the way. On a caught-up, quiet source this is the
/// source-attested idle heartbeat; on a busy source it is the first live commit
/// whose source-commit time is within `ready_lag` of now.
pub(super) async fn wait_for_ready(
    stream: &mut ChangesStream,
    context: &str,
) -> Result<ChangeEnvelope, anyhow::Error> {
    let deadline = std::time::Instant::now() + Duration::from_mins(1);
    loop {
        let envelope = next_envelope(stream, context).await?;
        if envelope.is_dataset_ready() {
            return Ok(envelope);
        }
        envelope.commit().await?;
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "dataset never reached Ready while waiting for {context}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_then_stream_changes() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = usize::from(container.host_port(5432)?);
    let source = setup_source_table(u16::try_from(port).expect("port fits in u16")).await?;

    let params = params_for(
        u16::try_from(port).expect("port fits in u16"),
        "spice_itest_slot_a",
        "spice_itest_pub_a",
    );
    let input = ReplicationStreamInput {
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
    };

    let mut stream = start_replication_stream(input);

    // --- 1. Bootstrap envelope: two rows, op="c" ---
    let envelope = next_envelope(&mut stream, "bootstrap envelope").await?;
    let (committer, change_batch, is_ready, _, _) =
        envelope.into_parts().expect("build change batch");
    let ops = change_batch
        .record
        .column_by_name("op")
        .expect("op column")
        .as_string::<i32>();
    assert_eq!(change_batch.record.num_rows(), 2);
    for i in 0..2 {
        assert_eq!(ops.value(i), "c");
    }
    // The post-snapshot bootstrap envelope is a not-ready boundary now:
    // readiness is lag-based and arrives via the live/heartbeat path below.
    assert!(
        !is_ready,
        "bootstrap boundary must not signal ready; readiness is lag-based"
    );
    // Exercise the commit path so the test mirrors runtime usage (bootstrap
    // commits are no-ops but regressions in the interface should break here).
    committer.commit().await?;

    // Readiness catch-up: once the live/heartbeat path is within `ready_lag`,
    // the dataset flips Ready.
    wait_for_ready(&mut stream, "bootstrap readiness catch-up")
        .await?
        .commit()
        .await?;

    // --- 2. Live insert ---
    source
        .simple_query("INSERT INTO public.repl_users VALUES (3, 'Charlie')")
        .await?;

    let envelope = next_change_envelope(&mut stream, "insert envelope").await?;
    {
        let change_batch = envelope.change_batch().expect("build change batch");
        let ops = change_batch
            .record
            .column_by_name("op")
            .expect("op")
            .as_string::<i32>();
        assert_eq!(change_batch.record.num_rows(), 1);
        assert_eq!(ops.value(0), "c");
        let data = change_batch.record.column_by_name("data").expect("data");
        let data_struct = data.as_struct();
        let id_col = data_struct
            .column_by_name("id")
            .expect("id")
            .as_primitive::<arrow::datatypes::Int32Type>();
        assert_eq!(id_col.value(0), 3);
    }
    envelope.commit().await?;

    // --- 3. Live update ---
    source
        .simple_query("UPDATE public.repl_users SET name = 'Alicia' WHERE id = 1")
        .await?;
    let envelope = next_change_envelope(&mut stream, "update envelope").await?;
    {
        let change_batch = envelope.change_batch().expect("build change batch");
        let ops = change_batch
            .record
            .column_by_name("op")
            .expect("op")
            .as_string::<i32>();
        assert_eq!(ops.value(0), "u");
    }
    envelope.commit().await?;

    // --- 4. Live delete ---
    source
        .simple_query("DELETE FROM public.repl_users WHERE id = 2")
        .await?;
    let envelope = next_change_envelope(&mut stream, "delete envelope").await?;
    {
        let change_batch = envelope.change_batch().expect("build change batch");
        let ops = change_batch
            .record
            .column_by_name("op")
            .expect("op")
            .as_string::<i32>();
        assert_eq!(ops.value(0), "d");
    }
    envelope.commit().await?;

    // --- 5. Non-persistent accelerator: snapshot forced on slot resume. ---
    // Dropping the stream and re-subscribing with `snapshot_on_resume` (set
    // by the connector for memory-mode accelerators) must re-deliver the full
    // table as a snapshot instead of resuming snapshot-less over an empty
    // accelerator. Current rows: {1 (Alicia), 3 (Charlie)}.
    drop(stream);
    let mut params = params_for(
        u16::try_from(port).expect("port fits in u16"),
        "spice_itest_slot_a",
        "spice_itest_pub_a",
    );
    params.snapshot_on_resume = true;
    let input = ReplicationStreamInput {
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
    };
    let mut stream = start_replication_stream(input);
    let envelope = next_envelope(&mut stream, "forced resume snapshot").await?;
    let (committer, change_batch, is_ready, _, _) =
        envelope.into_parts().expect("build change batch");
    assert_eq!(
        change_batch.record.num_rows(),
        2,
        "snapshot_on_resume must deliver the full table on an existing slot"
    );
    // The snapshot final envelope is a not-ready boundary now; readiness is
    // lag-based and follows from the live/heartbeat path once caught up.
    assert!(
        !is_ready,
        "forced resume snapshot boundary must not signal ready; readiness is lag-based"
    );
    committer.commit().await?;
    wait_for_ready(&mut stream, "forced resume readiness catch-up")
        .await?
        .commit()
        .await?;

    Ok(())
}

/// End-to-end regression for the incremental zero-copy `FrameReader` read path
/// (the streaming reader in the vendored `pgwire-replication` fork), driven
/// against a real Postgres:
///
/// 1. **Large value** — a single ~4 MiB row produces one WAL `XLogData` message
///    far larger than a socket read / TCP segment, so `FrameReader` must
///    assemble the frame across many `read_buf` calls (its incremental,
///    geometrically-growing buffer path). We assert the value round-trips with
///    exact length and content — a framing off-by-one would corrupt it.
/// 2. **Burst** — 1000 rows in a single transaction arrive as many frames
///    buffered together, exercising the tight drain loop
///    (`has_buffered_frame` + `next`). We assert every row id arrives exactly
///    once.
#[tokio::test(flavor = "multi_thread")]
async fn large_value_and_burst_replicate_intact() -> Result<(), anyhow::Error> {
    // Declared before any statements to satisfy clippy::items_after_statements.
    const BIG_LEN: usize = 4 * 1024 * 1024;
    const FIRST_ID: i32 = 1000;
    const LAST_ID: i32 = 1999;
    const BURST_ROWS: usize = 1000; // LAST_ID - FIRST_ID + 1

    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = usize::from(container.host_port(5432)?);
    let port_u16 = u16::try_from(port).expect("port fits in u16");
    let source = setup_big_table(port_u16).await?;

    let params = params_for(port_u16, "spice_itest_slot_big", "spice_itest_pub_big");
    let input = ReplicationStreamInput {
        dataset_name: "repl_big".into(),
        params,
        schema: big_schema(),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: "repl_big".into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::Block,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };
    let mut stream = start_replication_stream(input);

    // Bootstrap: the seed row arrives as a not-ready boundary; readiness is
    // lag-based and follows from the live/heartbeat path once caught up.
    let envelope = next_envelope(&mut stream, "bootstrap envelope").await?;
    let (committer, change_batch, is_ready, _, _) =
        envelope.into_parts().expect("build change batch");
    assert_eq!(change_batch.record.num_rows(), 1);
    assert!(
        !is_ready,
        "bootstrap boundary must not signal ready; readiness is lag-based"
    );
    committer.commit().await?;
    wait_for_ready(&mut stream, "bootstrap readiness catch-up")
        .await?
        .commit()
        .await?;

    // --- 1. Large value (~4 MiB): spans many socket reads, so the FrameReader
    // assembles one frame incrementally instead of in a single read. ---
    source
        .simple_query(&format!(
            "INSERT INTO public.repl_big VALUES (1, repeat('A', {BIG_LEN}))"
        ))
        .await?;

    let envelope = next_change_envelope(&mut stream, "large-value envelope").await?;
    {
        let change_batch = envelope.change_batch().expect("build change batch");
        assert_eq!(change_batch.record.num_rows(), 1);
        let data_struct = change_batch
            .record
            .column_by_name("data")
            .expect("data")
            .as_struct();
        let blob_col = data_struct
            .column_by_name("blob")
            .expect("blob")
            .as_string::<i32>();
        let received = blob_col.value(0);
        assert_eq!(
            received.len(),
            BIG_LEN,
            "large value must round-trip with exact length"
        );
        assert!(
            received.bytes().all(|b| b == b'A'),
            "large value content must be intact"
        );
    }
    envelope.commit().await?;

    // --- 2. Burst: 1000 rows in one transaction => many frames buffered
    // together, exercising the tight drain loop. ---
    source
        .simple_query(&format!(
            "INSERT INTO public.repl_big SELECT g, 'x' FROM generate_series({FIRST_ID}, {LAST_ID}) g"
        ))
        .await?;

    let mut seen = std::collections::BTreeSet::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while seen.len() < BURST_ROWS {
        let remaining = deadline
            .checked_duration_since(std::time::Instant::now())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "timed out collecting burst; got {} of {BURST_ROWS}",
                    seen.len()
                )
            })?;
        let envelope = tokio::time::timeout(remaining, stream.next())
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "burst stream ended early; got {} of {BURST_ROWS}",
                    seen.len()
                )
            })??;
        let (committer, change_batch, _, _, _) = envelope.into_parts().expect("build change batch");
        let data_struct = change_batch
            .record
            .column_by_name("data")
            .expect("data")
            .as_struct();
        let ids = data_struct
            .column_by_name("id")
            .expect("id")
            .as_primitive::<arrow::datatypes::Int32Type>();
        for i in 0..change_batch.record.num_rows() {
            seen.insert(ids.value(i));
        }
        committer.commit().await?;
    }
    assert_eq!(seen.len(), BURST_ROWS, "all burst rows must arrive");
    assert_eq!(*seen.iter().next().expect("min id"), FIRST_ID);
    assert_eq!(*seen.iter().next_back().expect("max id"), LAST_ID);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn two_replicas_have_independent_slots() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = usize::from(container.host_port(5432)?);
    let source = setup_source_table(u16::try_from(port).expect("port fits in u16")).await?;

    // Two independent consumers — same publication, distinct slots.
    let params_a = params_for(
        u16::try_from(port).expect("port fits in u16"),
        "spice_itest_slot_r1",
        "spice_itest_pub_r",
    );
    let params_b = params_for(
        u16::try_from(port).expect("port fits in u16"),
        "spice_itest_slot_r2",
        "spice_itest_pub_r",
    );

    let build_input = |p: ReplicationParams| ReplicationStreamInput {
        dataset_name: "repl_users".into(),
        params: p,
        schema: dataset_schema(),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: "repl_users".into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::Block,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };

    let mut stream_a = start_replication_stream(build_input(params_a));
    let mut stream_b = start_replication_stream(build_input(params_b));

    // Each replica should see its own bootstrap independently. Commit the
    // envelopes so the replication stream's LSN-ACK / back-pressure path
    // mirrors real runtime usage — otherwise confirmed_flush_lsn never
    // advances and the slot state can become inconsistent (source of flaky
    // WAL-retention / cleanup timing behavior).
    let env_a = tokio::time::timeout(Duration::from_secs(30), stream_a.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("bootstrap a missing"))??;
    let env_b = tokio::time::timeout(Duration::from_secs(30), stream_b.next())
        .await?
        .ok_or_else(|| anyhow::anyhow!("bootstrap b missing"))??;
    assert_eq!(
        env_a
            .change_batch()
            .expect("built change batch")
            .record
            .num_rows(),
        2
    );
    assert_eq!(
        env_b
            .change_batch()
            .expect("built change batch")
            .record
            .num_rows(),
        2
    );
    env_a.commit().await?;
    env_b.commit().await?;

    // A live insert should propagate to BOTH replicas.
    source
        .simple_query("INSERT INTO public.repl_users VALUES (4, 'Derek')")
        .await?;

    let live_a = next_change_envelope(&mut stream_a, "live a").await?;
    let live_b = next_change_envelope(&mut stream_b, "live b").await?;
    assert_eq!(
        live_a
            .change_batch()
            .expect("built change batch")
            .record
            .num_rows(),
        1
    );
    assert_eq!(
        live_b
            .change_batch()
            .expect("built change batch")
            .record
            .num_rows(),
        1
    );
    live_a.commit().await?;
    live_b.commit().await?;

    // Confirm each replica has its own slot in pg_replication_slots.
    let slots = source
        .query(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'spice_itest_slot_r%'",
            &[],
        )
        .await?;
    let names: Vec<String> = slots.iter().map(|r| r.get::<_, String>(0)).collect();
    assert!(names.contains(&"spice_itest_slot_r1".to_string()));
    assert!(names.contains(&"spice_itest_slot_r2".to_string()));

    // Clean up slots so subsequent runs don't trip on orphans.
    drop(stream_a);
    drop(stream_b);
    for slot in &["spice_itest_slot_r1", "spice_itest_slot_r2"] {
        drop_replication_slot_when_inactive(&source, slot).await?;
    }
    Ok(())
}

/// Two replicas that both find no publication race into `CREATE PUBLICATION`.
/// While the winner's transaction is still open, the loser blocks on the
/// publication name's unique index and, once the winner commits, fails with
/// SQLSTATE 23505 on `pg_publication_pubname_index` rather than 42710. That
/// replica's setup must still succeed, add its own table to the publication the
/// winner created for a different one, and turn on `publish_via_partition_root`,
/// which this winner (an older build, say) left off.
#[tokio::test(flavor = "multi_thread")]
async fn setup_survives_losing_a_concurrent_publication_create() -> Result<(), anyhow::Error> {
    const PUBLICATION: &str = "spice_itest_pub_race";
    const SLOT: &str = "spice_itest_slot_race";

    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = setup_source_table(port).await?;
    source
        .simple_query("CREATE TABLE public.repl_race_other (id int PRIMARY KEY)")
        .await?;

    // The winner: creates the publication for another table, without
    // `publish_via_partition_root`, and holds its transaction open, so its
    // catalog row is inserted but not committed.
    let winner = connect(port).await?;
    winner
        .batch_execute(&format!(
            "BEGIN; CREATE PUBLICATION {PUBLICATION} FOR TABLE public.repl_race_other"
        ))
        .await?;

    // The loser: Spice's setup for `repl_users` sees no committed publication
    // and goes on to create it.
    let params = params_for(port, SLOT, PUBLICATION);
    let setup = tokio::spawn(async move {
        data_components::postgres_replication::slot::setup_slot_and_publication(
            &params,
            "public",
            "repl_users",
        )
        .await
    });

    // Its `CREATE PUBLICATION` must be waiting on the winner's row, or this
    // test is not exercising the race.
    assert!(
        wait_until_blocked(&source, &format!("CREATE PUBLICATION \"{PUBLICATION}\"%")).await,
        "Spice's CREATE PUBLICATION never waited on the concurrent one, so the race was not reproduced"
    );

    winner.batch_execute("COMMIT").await?;

    let slot = setup.await?;
    assert!(
        slot.is_ok(),
        "setup after losing the CREATE PUBLICATION race must succeed, got: {:?}",
        slot.err()
    );

    let tables: Vec<String> = source
        .query(
            "SELECT tablename::text FROM pg_publication_tables \
             WHERE pubname = $1 ORDER BY tablename",
            &[&PUBLICATION],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(tables, ["repl_race_other", "repl_users"]);
    assert!(
        publishes_via_partition_root(&source, PUBLICATION).await?,
        "setup after losing the race must turn on publish_via_partition_root"
    );

    drop_replication_slot_when_inactive(&source, SLOT).await?;
    Ok(())
}

/// Two replicas that both find an existing publication without
/// `publish_via_partition_root` both run the `ALTER` that turns it on. The one
/// that loses fails with `tuple concurrently updated` (SQLSTATE XX000); its
/// setup must still succeed, since the option it wanted is now set.
#[tokio::test(flavor = "multi_thread")]
async fn setup_survives_losing_a_concurrent_publish_via_partition_root_repair()
-> Result<(), anyhow::Error> {
    const PUBLICATION: &str = "spice_itest_pub_repair_race";
    const SLOT: &str = "spice_itest_slot_repair_race";

    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let source = setup_source_table(port).await?;
    source
        .simple_query(&format!(
            "CREATE PUBLICATION {PUBLICATION} FOR TABLE public.repl_users"
        ))
        .await?;

    // The winner: turns the option on and holds its transaction open.
    let winner = connect(port).await?;
    winner
        .batch_execute(&format!(
            "BEGIN; ALTER PUBLICATION {PUBLICATION} SET (publish_via_partition_root = true)"
        ))
        .await?;

    // The loser: Spice's setup still sees the option off and runs the same ALTER.
    let params = params_for(port, SLOT, PUBLICATION);
    let setup = tokio::spawn(async move {
        data_components::postgres_replication::slot::setup_slot_and_publication(
            &params,
            "public",
            "repl_users",
        )
        .await
    });
    assert!(
        wait_until_blocked(
            &source,
            &format!("ALTER PUBLICATION \"{PUBLICATION}\" SET%")
        )
        .await,
        "Spice's ALTER PUBLICATION never waited on the concurrent one, so the race was not reproduced"
    );

    winner.batch_execute("COMMIT").await?;

    let slot = setup.await?;
    assert!(
        slot.is_ok(),
        "setup after losing the publish_via_partition_root race must succeed, got: {:?}",
        slot.err()
    );
    assert!(publishes_via_partition_root(&source, PUBLICATION).await?);

    drop_replication_slot_when_inactive(&source, SLOT).await?;
    Ok(())
}

async fn connect(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
    let (client, connection) = tokio_postgres::Config::new()
        .host("localhost")
        .port(port)
        .user("postgres")
        .password(common::PG_PASSWORD)
        .dbname("postgres")
        .connect(NoTls)
        .await?;
    tokio::spawn(async move {
        let _: Result<(), tokio_postgres::Error> = connection.await;
    });
    Ok(client)
}

/// Whether a session running a statement that matches `query_like` is waiting
/// on a lock, polled for up to 30 seconds.
async fn wait_until_blocked(source: &tokio_postgres::Client, query_like: &str) -> bool {
    crate::utils::wait_until_true(Duration::from_secs(30), || async {
        source
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND query LIKE $1",
                &[&query_like],
            )
            .await
            .is_ok_and(|row| row.get::<_, i64>(0) == 1)
    })
    .await
}

async fn publishes_via_partition_root(
    source: &tokio_postgres::Client,
    publication: &str,
) -> Result<bool, anyhow::Error> {
    Ok(source
        .query_one(
            "SELECT pubviaroot FROM pg_publication WHERE pubname = $1",
            &[&publication],
        )
        .await?
        .get(0))
}

/// JSON, JSONB and text retain `PostgreSQL`'s text representation through both
/// snapshot reads and binary pgoutput changes.
#[tokio::test(flavor = "multi_thread")]
async fn json_and_jsonb_snapshot_then_binary_wal_match_source_text() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let (port, _container) = common::replication_test_database().await?;
    let port = u16::try_from(port)?;
    let source = common::connect(port).await?;
    source.simple_query("DROP TABLE IF EXISTS public.repl_json_wire; CREATE TABLE public.repl_json_wire (id int PRIMARY KEY, json_value json, jsonb_value jsonb, text_value text); ALTER TABLE public.repl_json_wire REPLICA IDENTITY FULL").await?;
    let slot = "spice_itest_slot_json_wire";
    drop_replication_slot_when_inactive(&source, slot).await?;
    let values = [
        Some(r#"{ "z": [1, null], "a": true, "unicode": "한글 🦀" }"#),
        Some(r#"[1, {"nested": [true, null]}, "é"]"#),
        Some(r#""scalar 한글""#),
        Some("42.125"),
        Some("null"),
        None,
    ];
    for (index, value) in values.iter().enumerate() {
        let id = i32::try_from(index)?;
        source.execute("INSERT INTO public.repl_json_wire VALUES ($1, $2::text::json, $2::text::jsonb, $2::text)", &[&id, value]).await?;
    }
    let input = || ReplicationStreamInput {
        dataset_name: "repl_json_wire".into(),
        params: params_for(port, slot, "spice_itest_pub_json_wire"),
        schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("json_value", DataType::Utf8, true),
            Field::new("jsonb_value", DataType::Utf8, true),
            Field::new("text_value", DataType::Utf8, true),
        ])),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: "repl_json_wire".into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::Block,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };
    let mut stream = start_replication_stream(input());
    let snapshot = next_change_envelope(&mut stream, "JSON snapshot").await?;
    assert_eq!(num_rows(&snapshot), values.len());
    assert_json_wire_rows(&source, &snapshot, None).await?;
    snapshot.commit().await?;
    wait_for_ready(&mut stream, "JSON snapshot readiness")
        .await?
        .commit()
        .await?;

    for (index, value) in values.iter().enumerate() {
        let id = 100 + i32::try_from(index)?;
        source.execute("INSERT INTO public.repl_json_wire VALUES ($1, $2::text::json, $2::text::jsonb, $2::text)", &[&id, value]).await?;
        let envelope = next_change_envelope(&mut stream, "binary JSON INSERT").await?;
        assert_eq!(num_rows(&envelope), 1);
        assert_json_wire_rows(&source, &envelope, Some("c")).await?;
        envelope.commit().await?;
        let updated = values[(index + 1) % values.len()];
        source.execute("UPDATE public.repl_json_wire SET json_value=$2::text::json, jsonb_value=$2::text::jsonb, text_value=$2::text WHERE id=$1", &[&id, &updated]).await?;
        let envelope = next_change_envelope(&mut stream, "binary JSON UPDATE").await?;
        assert_json_wire_rows(&source, &envelope, Some("u")).await?;
        envelope.commit().await?;
        let expected_delete = source.query_one(
            "SELECT json_value::text, jsonb_value::text, text_value FROM public.repl_json_wire WHERE id=$1", &[&id]
        ).await?;
        source
            .execute("DELETE FROM public.repl_json_wire WHERE id=$1", &[&id])
            .await?;
        let envelope = next_change_envelope(&mut stream, "binary JSON DELETE").await?;
        let batch = envelope.change_batch()?;
        assert_eq!(
            batch
                .record
                .column_by_name("op")
                .expect("op")
                .as_string::<i32>()
                .value(0),
            "d"
        );
        assert_eq!(
            batch
                .record
                .column_by_name("data")
                .expect("data")
                .as_struct()
                .column_by_name("id")
                .expect("id")
                .as_primitive::<arrow::datatypes::Int32Type>()
                .value(0),
            id
        );
        let data = batch
            .record
            .column_by_name("data")
            .expect("data")
            .as_struct();
        for (column, name) in ["json_value", "jsonb_value", "text_value"]
            .iter()
            .enumerate()
        {
            let values = data
                .column_by_name(name)
                .expect("column")
                .as_string::<i32>();
            let actual = (!values.is_null(0)).then(|| values.value(0));
            let expected: Option<String> = expected_delete.get(column);
            assert_eq!(actual, expected.as_deref(), "DELETE id={id} column={name}");
        }
        envelope.commit().await?;
    }
    // A text-only change after JSONB changes proves that delivery continues.
    source
        .simple_query("UPDATE public.repl_json_wire SET text_value='after JSONB' WHERE id=0")
        .await?;
    let envelope = next_change_envelope(&mut stream, "following text UPDATE").await?;
    assert_json_wire_rows(&source, &envelope, Some("u")).await?;
    envelope.commit().await?;
    drop(stream);
    drop_replication_slot_when_inactive(&source, slot).await?;
    Ok(())
}

async fn assert_json_wire_rows(
    source: &tokio_postgres::Client,
    envelope: &ChangeEnvelope,
    expected_op: Option<&str>,
) -> Result<(), anyhow::Error> {
    let batch = envelope.change_batch()?;
    let data = batch
        .record
        .column_by_name("data")
        .expect("data")
        .as_struct();
    for row in 0..batch.record.num_rows() {
        if let Some(op) = expected_op {
            assert_eq!(
                batch
                    .record
                    .column_by_name("op")
                    .expect("op")
                    .as_string::<i32>()
                    .value(row),
                op
            );
        }
        let id = data
            .column_by_name("id")
            .expect("id")
            .as_primitive::<arrow::datatypes::Int32Type>()
            .value(row);
        let expected = source.query_one("SELECT json_value::text, jsonb_value::text, text_value FROM public.repl_json_wire WHERE id=$1", &[&id]).await?;
        for (column, name) in ["json_value", "jsonb_value", "text_value"]
            .iter()
            .enumerate()
        {
            let actual = data
                .column_by_name(name)
                .expect("column")
                .as_string::<i32>();
            let expected: Option<String> = expected.get(column);
            let actual = (!actual.is_null(row)).then(|| actual.value(row));
            assert_eq!(actual, expected.as_deref(), "id={id} column={name}");
        }
    }
    Ok(())
}

/// Arrow schema covering every column type that has a distinct binary decoder,
/// used by [`wide_column_types_binary_matches_text`].
fn wide_schema() -> SchemaRef {
    use arrow::datatypes::TimeUnit;
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v_bool", DataType::Boolean, true),
        Field::new("v_i2", DataType::Int16, true),
        Field::new("v_i8", DataType::Int64, true),
        Field::new("v_f4", DataType::Float32, true),
        Field::new("v_f8", DataType::Float64, true),
        Field::new("v_num", DataType::Decimal128(15, 2), true),
        Field::new("v_date", DataType::Date32, true),
        Field::new(
            "v_ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        ),
        Field::new("v_text", DataType::Utf8, true),
    ]))
}

/// Every column type Postgres emits in pgoutput's *binary* format must decode to
/// exactly the same Arrow value as its text form. The runtime now requests
/// binary output by default, so this drives a wide-typed table end-to-end under
/// BOTH [`PgOutputFormat::Binary`] and [`PgOutputFormat::Text`] and asserts the
/// same decoded values for each — proving the binary decoders (including the
/// hand-written numeric/date/timestamp paths) match the text fallback, and
/// keeping the text path exercised now that binary is the default.
#[tokio::test(flavor = "multi_thread")]
async fn wide_column_types_binary_matches_text() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));
    let (port, _container) = common::replication_test_database().await?;
    let port = u16::try_from(port).expect("port fits in u16");

    // Same scenario, both wire formats. Distinct table/slot/publication per run
    // keeps them fully isolated.
    run_wide_types_scenario(port, PgOutputFormat::Binary, "bin").await?;
    run_wide_types_scenario(port, PgOutputFormat::Text, "txt").await?;
    Ok(())
}

async fn run_wide_types_scenario(
    port: u16,
    format: PgOutputFormat,
    tag: &str,
) -> Result<(), anyhow::Error> {
    use arrow::datatypes::{
        Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
        TimestampNanosecondType,
    };

    let table = format!("repl_wide_{tag}");
    let slot = format!("spice_wide_slot_{tag}");
    let publication = format!("spice_wide_pub_{tag}");

    // Fresh, empty source table — we drive the live binary WAL decode path with
    // INSERT/UPDATE/DELETE (bootstrap is skipped below), not the snapshot path.
    let mut cfg = tokio_postgres::Config::new();
    cfg.host("localhost")
        .port(port)
        .user("postgres")
        .password(common::PG_PASSWORD)
        .dbname("postgres");
    let (source, connection) = cfg.connect(NoTls).await?;
    tokio::spawn(async move {
        let _: Result<(), tokio_postgres::Error> = connection.await;
    });
    source
        .simple_query(&format!(
            "CREATE TABLE IF NOT EXISTS public.{table} (\
               id int4 PRIMARY KEY, v_bool boolean, v_i2 int2, v_i8 int8, v_f4 float4, \
               v_f8 float8, v_num numeric(15,2), v_date date, v_ts timestamp, v_text text)"
        ))
        .await?;
    source
        .simple_query(&format!("TRUNCATE public.{table}"))
        .await?;

    let mut params = params_for(port, &slot, &publication);
    // Skip bootstrap so the row arrives via the pgoutput WAL path (the decoder
    // under test), not the snapshot reader.
    params.initial_snapshot = false;
    params.pg_output_format = format;
    let input = ReplicationStreamInput {
        dataset_name: table.clone(),
        params,
        schema: wide_schema(),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: table.clone(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::Block,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };
    let mut stream = start_replication_stream(input);

    // `initial_snapshot: false` emits no snapshot and no immediate ready signal
    // (the prelude is empty under lag-based readiness). Wait for the dataset to
    // reach Ready via the caught-up idle heartbeat — receiving that envelope
    // also proves the slot is established, so the INSERT below is captured on
    // the WAL path.
    wait_for_ready(&mut stream, &format!("skip-bootstrap readiness ({tag})"))
        .await?
        .commit()
        .await?;

    // --- INSERT: one row exercising every binary type decoder ---
    source
        .simple_query(&format!(
            "INSERT INTO public.{table} VALUES \
             (1, true, 12345, 9000000000, 1.5, 2.5, 172799.49, '2000-01-01', \
              '2000-01-01 00:00:00', 'hello world')"
        ))
        .await?;
    let env = next_change_envelope(&mut stream, &format!("insert envelope ({tag})")).await?;
    let (committer, batch, _, _, _) = env.into_parts().expect("build change batch");
    assert_eq!(
        batch
            .record
            .column_by_name("op")
            .expect("op")
            .as_string::<i32>()
            .value(0),
        "c",
        "insert op ({tag})"
    );
    let data = batch.record.column_by_name("data").expect("data");
    let data = data.as_struct();
    assert_eq!(
        data.column_by_name("id")
            .expect("id")
            .as_primitive::<Int32Type>()
            .value(0),
        1,
        "id ({tag})"
    );
    assert!(
        data.column_by_name("v_bool")
            .expect("v_bool")
            .as_boolean()
            .value(0),
        "v_bool ({tag})"
    );
    assert_eq!(
        data.column_by_name("v_i2")
            .expect("v_i2")
            .as_primitive::<Int16Type>()
            .value(0),
        12345,
        "v_i2 ({tag})"
    );
    assert_eq!(
        data.column_by_name("v_i8")
            .expect("v_i8")
            .as_primitive::<Int64Type>()
            .value(0),
        9_000_000_000,
        "v_i8 ({tag})"
    );
    assert!(
        (data
            .column_by_name("v_f4")
            .expect("v_f4")
            .as_primitive::<Float32Type>()
            .value(0)
            - 1.5)
            .abs()
            < f32::EPSILON,
        "v_f4 ({tag})"
    );
    assert!(
        (data
            .column_by_name("v_f8")
            .expect("v_f8")
            .as_primitive::<Float64Type>()
            .value(0)
            - 2.5)
            .abs()
            < f64::EPSILON,
        "v_f8 ({tag})"
    );
    // numeric(15,2) 172799.49 -> i128 scaled by 2.
    assert_eq!(
        data.column_by_name("v_num")
            .expect("v_num")
            .as_primitive::<Decimal128Type>()
            .value(0),
        17_279_949,
        "v_num ({tag})"
    );
    // date 2000-01-01 == the Postgres epoch: 10957 days after the Unix epoch.
    assert_eq!(
        data.column_by_name("v_date")
            .expect("v_date")
            .as_primitive::<Date32Type>()
            .value(0),
        10_957,
        "v_date ({tag})"
    );
    // timestamp 2000-01-01 00:00:00 in nanoseconds since the Unix epoch.
    assert_eq!(
        data.column_by_name("v_ts")
            .expect("v_ts")
            .as_primitive::<TimestampNanosecondType>()
            .value(0),
        946_684_800_000_000_000,
        "v_ts ({tag})"
    );
    assert_eq!(
        data.column_by_name("v_text")
            .expect("v_text")
            .as_string::<i32>()
            .value(0),
        "hello world",
        "v_text ({tag})"
    );
    committer.commit().await?;

    // --- UPDATE: change numeric / bool / text / int8 ---
    source
        .simple_query(&format!(
            "UPDATE public.{table} SET v_num = 1.00, v_bool = false, \
             v_text = 'updated', v_i8 = -1 WHERE id = 1"
        ))
        .await?;
    let env = next_change_envelope(&mut stream, &format!("update envelope ({tag})")).await?;
    let (committer, batch, _, _, _) = env.into_parts().expect("build change batch");
    assert_eq!(
        batch
            .record
            .column_by_name("op")
            .expect("op")
            .as_string::<i32>()
            .value(0),
        "u",
        "update op ({tag})"
    );
    let data = batch.record.column_by_name("data").expect("data");
    let data = data.as_struct();
    assert_eq!(
        data.column_by_name("v_num")
            .expect("v_num")
            .as_primitive::<Decimal128Type>()
            .value(0),
        100,
        "updated v_num ({tag})"
    );
    assert!(
        !data
            .column_by_name("v_bool")
            .expect("v_bool")
            .as_boolean()
            .value(0),
        "updated v_bool ({tag})"
    );
    assert_eq!(
        data.column_by_name("v_text")
            .expect("v_text")
            .as_string::<i32>()
            .value(0),
        "updated",
        "updated v_text ({tag})"
    );
    assert_eq!(
        data.column_by_name("v_i8")
            .expect("v_i8")
            .as_primitive::<Int64Type>()
            .value(0),
        -1,
        "updated v_i8 ({tag})"
    );
    committer.commit().await?;

    // --- DELETE ---
    source
        .simple_query(&format!("DELETE FROM public.{table} WHERE id = 1"))
        .await?;
    let env = next_change_envelope(&mut stream, &format!("delete envelope ({tag})")).await?;
    let (committer, batch, _, _, _) = env.into_parts().expect("build change batch");
    assert_eq!(
        batch
            .record
            .column_by_name("op")
            .expect("op")
            .as_string::<i32>()
            .value(0),
        "d",
        "delete op ({tag})"
    );
    committer.commit().await?;

    drop(stream);
    drop_replication_slot_when_inactive(&source, &slot).await?;
    Ok(())
}

/// Lag-based readiness must gate a resume that has a backlog to drain: a
/// replayed WAL commit whose source-commit time is older than `ready_lag` is
/// NOT ready, and the dataset only reaches Ready once the stream catches up to
/// the source head. The 3s sleep is intentional — the readiness threshold is a
/// time-based property, so time itself is under test here.
#[tokio::test(flavor = "multi_thread")]
async fn resume_with_stale_backlog_is_not_ready_until_caught_up() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = usize::from(container.host_port(5432)?);
    let port = u16::try_from(port).expect("port fits in u16");
    let source = setup_source_table(port).await?;

    let slot = "spice_itest_slot_stale";
    let publication = "spice_itest_pub_stale";
    let build_input = || ReplicationStreamInput {
        dataset_name: "repl_users".into(),
        params: params_for(port, slot, publication),
        schema: dataset_schema(),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: "repl_users".into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::Block,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };

    // Cold bootstrap, then let the caught-up source reach Ready. Committing the
    // envelopes advances the slot's confirmed_flush_lsn so the resume below only
    // replays the gap written while detached.
    let mut stream = start_replication_stream(build_input());
    let boot = next_envelope(&mut stream, "bootstrap boundary").await?;
    assert!(
        !boot.is_dataset_ready(),
        "bootstrap boundary must not signal ready; readiness is lag-based"
    );
    boot.commit().await?;
    wait_for_ready(&mut stream, "initial readiness")
        .await?
        .commit()
        .await?;
    drop(stream);

    // Create a backlog that will be stale by the time it replays: insert a row,
    // then wait past `ready_lag` (2s) so its WAL-commit source time is old.
    source
        .simple_query("INSERT INTO public.repl_users VALUES (7, 'Grace')")
        .await?;
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Resume on the same slot (snapshot-less): the replayed insert (id 7) is
    // older than `ready_lag`, so its commit envelope must NOT mark the dataset
    // ready. At-least-once means earlier already-applied changes may replay
    // first — skip until id 7 arrives.
    let mut stream = start_replication_stream(build_input());
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let envelope = next_change_envelope(&mut stream, "stale replayed insert").await?;
        let is_ready = envelope.is_dataset_ready();
        let ids: Vec<i32> = {
            let data = envelope
                .change_batch()
                .expect("built change batch")
                .record
                .column_by_name("data")
                .expect("data column");
            let id_col = data
                .as_struct()
                .column_by_name("id")
                .expect("id column")
                .as_primitive::<arrow::datatypes::Int32Type>();
            (0..id_col.len()).map(|i| id_col.value(i)).collect()
        };
        envelope.commit().await?;
        if ids.contains(&7) {
            assert!(
                !is_ready,
                "a replayed commit older than ready_lag must not mark the dataset ready"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "never received the stale backlog insert (id 7) after resume"
        );
    }

    // Once caught up to the head, the dataset reaches Ready (a fresh idle
    // heartbeat stamped with the current source clock).
    wait_for_ready(&mut stream, "catch-up readiness")
        .await?
        .commit()
        .await?;

    drop(stream);
    drop_replication_slot_when_inactive(&source, slot).await?;
    Ok(())
}

/// The `k` column of an envelope's change batch, which must carry exactly one row.
fn single_change_value(envelope: &ChangeEnvelope) -> (i64, arrow::array::ArrayRef) {
    let batch = envelope.change_batch().expect("built change batch");
    assert_eq!(batch.record.num_rows(), 1, "expected one change");
    let data = batch
        .record
        .column_by_name("data")
        .expect("data column")
        .as_struct();
    let id = data
        .column_by_name("id")
        .expect("id column")
        .as_primitive::<arrow::datatypes::Int64Type>()
        .value(0);
    (id, Arc::clone(data.column_by_name("k").expect("k column")))
}

/// Start a stream over a fresh `public.<table> (id bigint primary key, k integer)`
/// holding three rows, and drive it to Ready.
async fn start_alter_type_stream(
    port: u16,
    table: &str,
    policy: SchemaEvolutionPolicy,
) -> Result<(tokio_postgres::Client, ChangesStream), anyhow::Error> {
    let source = common::connect(port).await?;
    source
        .simple_query(&format!(
            "CREATE TABLE public.{table} (id bigint PRIMARY KEY, k integer); \
             INSERT INTO public.{table} VALUES (1, 10), (2, 20), (3, 30);"
        ))
        .await?;
    let input = ReplicationStreamInput {
        dataset_name: table.into(),
        params: params_for(port, &format!("{table}_slot"), &format!("{table}_pub")),
        schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int32, true),
        ])),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: table.into(),
        metrics: ReplicationMetricsCollector::new(),
        policy,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };
    let mut stream = start_replication_stream(input);
    let boot = next_envelope(&mut stream, "bootstrap").await?;
    assert_eq!(num_rows(&boot), 3, "bootstrap delivers the three seed rows");
    boot.commit().await?;
    wait_for_ready(&mut stream, "readiness")
        .await?
        .commit()
        .await?;
    Ok((source, stream))
}

/// Regression test for #14718: the first change after a source column's type
/// changed is decoded with the new type.
///
/// Postgres sends a table's `Relation` message only before the first change on
/// it in a session, so when that change follows an `ALTER COLUMN ... TYPE`, the
/// first `Relation` the stream sees already carries the new type. The stream
/// must still see that the type differs from the one the dataset registered.
#[tokio::test(flavor = "multi_thread")]
async fn first_change_after_column_type_change_decodes_with_the_new_type()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;

    // `sync_all_columns` widens `k` to `Float64` live and carries 1.5 exactly.
    let (source, mut stream) = start_alter_type_stream(
        port,
        "alter_type_sync",
        SchemaEvolutionPolicy::SyncAllColumns,
    )
    .await?;
    source
        .simple_query(
            "ALTER TABLE public.alter_type_sync ALTER COLUMN k TYPE double precision; \
             INSERT INTO public.alter_type_sync VALUES (4, 1.5);",
        )
        .await?;
    let envelope = next_change_envelope(&mut stream, "insert after widening").await?;
    let (id, k) = single_change_value(&envelope);
    assert_eq!(id, 4);
    assert_eq!(k.data_type(), &DataType::Float64, "k is widened to Float64");
    assert_eq!(
        k.as_primitive::<arrow::datatypes::Float64Type>()
            .value(0)
            .to_bits(),
        1.5f64.to_bits()
    );
    envelope.commit().await?;
    drop(stream);

    // `block` keeps the registered `Int32`: a value the new type holds that
    // `Int32` represents exactly is applied, and one it cannot is an error that
    // names the column, never a truncated row.
    let (source, mut stream) =
        start_alter_type_stream(port, "alter_type_block", SchemaEvolutionPolicy::Block).await?;
    source
        .simple_query(
            "ALTER TABLE public.alter_type_block ALTER COLUMN k TYPE double precision; \
             INSERT INTO public.alter_type_block VALUES (4, 2.0);",
        )
        .await?;
    let envelope = next_change_envelope(&mut stream, "exact insert under block").await?;
    let (id, k) = single_change_value(&envelope);
    assert_eq!(id, 4);
    assert_eq!(
        k.data_type(),
        &DataType::Int32,
        "block keeps the registered type"
    );
    assert_eq!(k.as_primitive::<arrow::datatypes::Int32Type>().value(0), 2);
    envelope.commit().await?;

    source
        .simple_query("INSERT INTO public.alter_type_block VALUES (5, 2.5)")
        .await?;
    let envelope = next_envelope(&mut stream, "lossy insert under block").await?;
    let error = envelope
        .change_batch()
        .expect_err("2.5 cannot be stored in an Int32 column")
        .to_string();
    assert!(
        error.contains(
            "column 'k': postgres_replication: the float8 value 2.5 (type oid 701) cannot be \
             stored in the dataset's `Int32` column without loss"
        ),
        "unexpected error: {error}"
    );
    Ok(())
}

/// A stream that resumes with WAL from both sides of a column type change still
/// unconsumed keeps applying it. The dataset is registered from the source as it
/// is now (`k` already `double precision`), so the first `Relation` the resumed
/// stream receives describes an older, narrower type than the registered one;
/// its values are widened into the registered type rather than refused.
#[tokio::test(flavor = "multi_thread")]
async fn resume_across_a_column_type_change_applies_wal_from_both_sides()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let table = "alter_type_resume";
    let (source, stream) =
        start_alter_type_stream(port, table, SchemaEvolutionPolicy::SyncAllColumns).await?;
    drop(stream);
    // Model a restart: the changes below are written while no stream holds the
    // slot, so the resumed stream reads them in a new replication session.
    let slot = format!("{table}_slot");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let active: bool = source
            .query_one(
                "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await?
            .get(0);
        if !active {
            break;
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "slot {slot} stayed active after its stream was dropped"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // One transaction each: a multi-statement `simple_query` would run as one.
    for statement in [
        format!("INSERT INTO public.{table} VALUES (4, 7)"),
        format!("ALTER TABLE public.{table} ALTER COLUMN k TYPE double precision"),
        format!("INSERT INTO public.{table} VALUES (5, 1.5)"),
    ] {
        source.simple_query(&statement).await?;
    }

    let input = ReplicationStreamInput {
        dataset_name: table.into(),
        params: params_for(port, &format!("{table}_slot"), &format!("{table}_pub")),
        schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Float64, true),
        ])),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: table.into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::SyncAllColumns,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };
    let mut stream = start_replication_stream(input);
    let mut seen = Vec::new();
    while seen.len() < 2 {
        let envelope = next_change_envelope(&mut stream, "replayed inserts").await?;
        let (id, k) = single_change_value(&envelope);
        assert_eq!(
            k.data_type(),
            &DataType::Float64,
            "k stays the registered Float64"
        );
        seen.push((
            id,
            k.as_primitive::<arrow::datatypes::Float64Type>()
                .value(0)
                .to_bits(),
        ));
        envelope.commit().await?;
    }
    assert_eq!(seen, vec![(4, 7.0f64.to_bits()), (5, 1.5f64.to_bits())]);
    Ok(())
}

/// The dataset's schema is inferred before the stream reads the source catalog,
/// so on a restart a type change can land between the two: the registered
/// schema still says `Int32` while the catalog, and the first `Relation`,
/// already say `double precision`. The resumed stream must still widen it.
#[tokio::test(flavor = "multi_thread")]
async fn a_type_change_between_registration_and_join_is_still_adopted() -> Result<(), anyhow::Error>
{
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let table = "alter_type_before_join";
    let (source, stream) =
        start_alter_type_stream(port, table, SchemaEvolutionPolicy::SyncAllColumns).await?;
    drop(stream);
    let slot = format!("{table}_slot");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let active: bool = source
            .query_one(
                "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await?
            .get(0);
        if !active {
            break;
        }
        anyhow::ensure!(
            std::time::Instant::now() < deadline,
            "slot {slot} stayed active after its stream was dropped"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    source
        .simple_query(&format!(
            "ALTER TABLE public.{table} ALTER COLUMN k TYPE double precision"
        ))
        .await?;

    // Resumed with the schema registered before the `ALTER`.
    let input = ReplicationStreamInput {
        dataset_name: table.into(),
        params: params_for(port, &slot, &format!("{table}_pub")),
        schema: Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", DataType::Int32, true),
        ])),
        primary_keys: vec!["id".into()],
        schema_name: "public".into(),
        table_name: table.into(),
        metrics: ReplicationMetricsCollector::new(),
        policy: SchemaEvolutionPolicy::SyncAllColumns,
        applied_lsn_store: Arc::new(NoopAppliedLsnStore),
        write_back_registry: None,
    };
    let mut stream = start_replication_stream(input);
    source
        .simple_query(&format!("INSERT INTO public.{table} VALUES (4, 1.5)"))
        .await?;
    let envelope = next_change_envelope(&mut stream, "insert after the earlier change").await?;
    let (id, k) = single_change_value(&envelope);
    assert_eq!(id, 4);
    assert_eq!(k.data_type(), &DataType::Float64, "k is widened to Float64");
    assert_eq!(
        k.as_primitive::<arrow::datatypes::Float64Type>()
            .value(0)
            .to_bits(),
        1.5f64.to_bits()
    );
    envelope.commit().await?;
    Ok(())
}

/// Under `block`, an `integer` column changed to `oid` keeps the registered
/// `Int32` type, and an `oid` value that type holds is applied as it.
#[tokio::test(flavor = "multi_thread")]
async fn block_applies_an_oid_value_into_the_registered_integer_column() -> Result<(), anyhow::Error>
{
    let _tracing = init_tracing(Some("data_components::postgres_replication=debug,info"));

    let container = common::start_postgres_docker_container_with_logical_wal().await?;
    let port = container.host_port(5432)?;
    let table = "alter_type_oid_block";
    let (source, mut stream) =
        start_alter_type_stream(port, table, SchemaEvolutionPolicy::Block).await?;
    source
        .simple_query(&format!(
            "ALTER TABLE public.{table} ALTER COLUMN k TYPE oid USING k::oid; \
             INSERT INTO public.{table} VALUES (4, 42);"
        ))
        .await?;
    let envelope = next_change_envelope(&mut stream, "oid insert under block").await?;
    let (id, k) = single_change_value(&envelope);
    assert_eq!(id, 4);
    assert_eq!(
        k.data_type(),
        &DataType::Int32,
        "block keeps the registered type"
    );
    assert_eq!(k.as_primitive::<arrow::datatypes::Int32Type>().value(0), 42);
    envelope.commit().await?;
    Ok(())
}

pub(super) async fn drop_replication_slot_when_inactive(
    source: &tokio_postgres::Client,
    slot: &str,
) -> Result<(), anyhow::Error> {
    let start_time = std::time::Instant::now();
    let timeout = Duration::from_secs(10);
    let mut last_error = None;

    while start_time.elapsed() <= timeout {
        match source
            .query("SELECT pg_drop_replication_slot($1)", &[&slot])
            .await
        {
            Ok(_) => return Ok(()),
            Err(error) if error.code() == Some(&SqlState::UNDEFINED_OBJECT) => return Ok(()),
            Err(error) => last_error = Some(error.to_string()),
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    Err(anyhow::anyhow!(
        "Timed out waiting to drop Postgres replication slot {slot}. Last error: {}",
        last_error.unwrap_or_else(|| "none".to_string())
    ))
}

/// Compare complete rows, including NULLs and duplicates, against PostgreSQL.
/// The internal threshold injection keeps these fixtures small; a Spicepod
/// cannot request it, which is why this coverage lives in the integration binary.
async fn assert_snapshot_rows(
    client: &tokio_postgres::Client,
    port: u16,
    table: &str,
    pages_per_reader: u32,
) -> Result<usize, anyhow::Error> {
    use std::num::NonZeroU32;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use data_components::postgres_replication::bootstrap::{
        SnapshotInput, snapshot_stream_for_test,
    };

    let oracle = client
        .query(&format!("SELECT id, name FROM public.{table}"), &[])
        .await?;
    let mut expected: Vec<(i32, Option<String>)> =
        oracle.iter().map(|row| (row.get(0), row.get(1))).collect();
    assert!(
        !expected.is_empty(),
        "snapshot comparison must exercise rows"
    );
    expected.sort();
    let readers = Arc::new(AtomicUsize::new(0));
    let mut params = params_for(port, "unused_snapshot_slot", "unused_snapshot_publication");
    params.bootstrap_batch_size = 127;
    let stream = snapshot_stream_for_test(
        SnapshotInput {
            params,
            schema_name: "public".into(),
            table_name: table.into(),
            dataset_schema: dataset_schema(),
            primary_keys: vec!["id".into()],
            dataset_name: format!("snapshot_{table}"),
            metrics: ReplicationMetricsCollector::new(),
        },
        NonZeroU32::new(pages_per_reader).expect("positive test threshold"),
        Arc::clone(&readers),
    )?;
    let mut stream = Box::pin(stream);
    let mut actual = Vec::new();
    let mut mutated = false;
    tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(envelope) = stream.next().await {
            let envelope = envelope.map_err(|e| anyhow::anyhow!("snapshot failed: {e}"))?;
            assert!(!envelope.is_dataset_ready(), "bootstrap remains lag-based");
            let batch = envelope.change_batch()?.data_batch();
            let ids = batch.column(0).as_any().downcast_ref::<arrow::array::Int32Array>()
                .expect("id int4");
            let names = batch.column(1).as_any().downcast_ref::<arrow::array::StringArray>()
                .expect("name text");
            for row in 0..batch.num_rows() {
                actual.push((ids.value(row), if names.is_null(row) {
                    None
                } else {
                    Some(names.value(row).to_string())
                }));
            }
            if !mutated && batch.num_rows() > 0 {
                // These committed writes must remain invisible to every reader,
                // including a reader that imports the exported snapshot later.
                client.batch_execute(&format!(
                    "INSERT INTO public.{table} VALUES (-1, 'late'); DELETE FROM public.{table} WHERE id = 7; UPDATE public.{table} SET name = 'changed' WHERE id = 8"
                )).await?;
                mutated = true;
            }
        }
        Ok::<(), anyhow::Error>(())
    }).await??;
    assert!(mutated, "writes must overlap the snapshot stream");
    assert_eq!(actual.len(), expected.len(), "snapshot row count");
    actual.sort();
    assert_eq!(
        actual, expected,
        "snapshot must match the full source row multiset"
    );
    Ok(readers.load(Ordering::Acquire))
}

#[test]
fn test_parallel_snapshot_matches_postgres() -> Result<(), anyhow::Error> {
    // Install a deterministic multi-core entitlement in a child process, never
    // a process-global override that races other tests in this binary.
    if cpu_budget::testing::isolated_budget(
        "postgres::replication::test_parallel_snapshot_matches_postgres",
    )
    .map_err(anyhow::Error::msg)?
        == cpu_budget::testing::Isolation::Parent
    {
        return Ok(());
    }
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
        let container = common::start_postgres_docker_container().await?;
        let port = container.host_port(5432)?;
        let client = common::connect(port).await?;
        client.batch_execute(
            "CREATE TABLE public.snapshot_parallel (id int PRIMARY KEY, name text); INSERT INTO public.snapshot_parallel SELECT i, CASE WHEN i % 11 = 0 THEN NULL ELSE repeat(md5(i::text), 8) END FROM generate_series(1, 20000) i; ANALYZE public.snapshot_parallel"
        ).await?;
        let readers = assert_snapshot_rows(&client, port, "snapshot_parallel", 8).await?;
        assert!(readers > 1, "test must run parallel range readers, got {readers}");
        Ok(())
    })
}

#[tokio::test]
async fn test_small_snapshot_matches_postgres() -> Result<(), anyhow::Error> {
    let container = common::start_postgres_docker_container().await?;
    let port = container.host_port(5432)?;
    let client = common::connect(port).await?;
    client.batch_execute(
        "CREATE TABLE public.snapshot_small (id int PRIMARY KEY, name text); INSERT INTO public.snapshot_small SELECT i, CASE WHEN i % 3 = 0 THEN NULL ELSE 'same' END FROM generate_series(1, 17) i; ANALYZE public.snapshot_small"
    ).await?;
    assert_eq!(
        assert_snapshot_rows(&client, port, "snapshot_small", 131_072).await?,
        1
    );
    Ok(())
}

#[test]
fn test_inherited_snapshot_matches_postgres() -> Result<(), anyhow::Error> {
    if cpu_budget::testing::isolated_budget(
        "postgres::replication::test_inherited_snapshot_matches_postgres",
    )
    .map_err(anyhow::Error::msg)?
        == cpu_budget::testing::Isolation::Parent
    {
        return Ok(());
    }
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
    let container = common::start_postgres_docker_container().await?;
    let port = container.host_port(5432)?;
    let client = common::connect(port).await?;
    client.batch_execute(
        "CREATE TABLE public.snapshot_parent (id int, name text); CREATE TABLE public.snapshot_child () INHERITS (public.snapshot_parent); INSERT INTO public.snapshot_parent SELECT i, CASE WHEN i % 11 = 0 THEN NULL ELSE repeat(md5(i::text), 8) END FROM generate_series(1, 20000) i; INSERT INTO public.snapshot_child SELECT * FROM ONLY public.snapshot_parent WHERE id <= 100; ANALYZE public.snapshot_parent"
    ).await?;
    // Child duplicates must be retained: fallback SELECT does not add ONLY.
    assert_eq!(
        assert_snapshot_rows(&client, port, "snapshot_parent", 8).await?,
        1
    );
    Ok(())
    })
}

type SnapshotRows = Vec<(i32, Option<String>)>;

/// Run a parallel-eligible snapshot of `schema.table` with `hooks`, returning
/// the reader count the probe chose and either the rows or the stream's error.
async fn snapshot_with_hooks(
    port: u16,
    schema: &str,
    table: &str,
    hooks_for: impl FnOnce(
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) -> data_components::postgres_replication::bootstrap::SnapshotTestHooks,
) -> Result<(usize, Result<SnapshotRows, String>), anyhow::Error> {
    use std::num::NonZeroU32;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use data_components::postgres_replication::bootstrap::{
        SnapshotInput, snapshot_stream_with_hooks_for_test,
    };

    let readers = Arc::new(AtomicUsize::new(0));
    let probe_readers = Arc::new(AtomicUsize::new(0));
    let hooks = hooks_for(Arc::clone(&readers), Arc::clone(&probe_readers));
    let mut params = params_for(port, "unused_snapshot_slot", "unused_snapshot_publication");
    params.bootstrap_batch_size = 127;
    let stream = snapshot_stream_with_hooks_for_test(
        SnapshotInput {
            params,
            schema_name: schema.into(),
            table_name: table.into(),
            dataset_schema: dataset_schema(),
            primary_keys: vec!["id".into()],
            dataset_name: format!("snapshot_{schema}_{table}"),
            metrics: ReplicationMetricsCollector::new(),
        },
        NonZeroU32::new(8).expect("positive test threshold"),
        Arc::clone(&readers),
        hooks,
    )?;
    let mut stream = Box::pin(stream);
    let mut rows: SnapshotRows = Vec::new();
    let outcome = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(envelope) = stream.next().await {
            let envelope = match envelope {
                Ok(envelope) => envelope,
                Err(error) => return Err(error.to_string()),
            };
            let batch = envelope
                .change_batch()
                .map_err(|e| e.to_string())?
                .data_batch();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .expect("id int4");
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .expect("name text");
            for row in 0..batch.num_rows() {
                rows.push((
                    ids.value(row),
                    if names.is_null(row) {
                        None
                    } else {
                        Some(names.value(row).to_string())
                    },
                ));
            }
        }
        Ok(())
    })
    .await?;
    rows.sort();
    Ok((
        probe_readers.load(Ordering::Acquire),
        outcome.map(|()| rows),
    ))
}

/// A hook that records the reader count the probe chose, then runs `sql`.
fn probe_then_execute(
    port: u16,
    readers: Arc<std::sync::atomic::AtomicUsize>,
    probe_readers: Arc<std::sync::atomic::AtomicUsize>,
    sql: &'static str,
) -> data_components::postgres_replication::bootstrap::SnapshotHook {
    use std::sync::atomic::Ordering;
    Arc::new(move || {
        let readers = Arc::clone(&readers);
        let probe_readers = Arc::clone(&probe_readers);
        Box::pin(async move {
            probe_readers.store(readers.load(Ordering::Acquire), Ordering::Release);
            let client = common::connect(port).await.expect("connect for the hook");
            client.batch_execute(sql).await.expect("hook DDL");
        })
    })
}

async fn source_rows(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Result<SnapshotRows, anyhow::Error> {
    let mut rows: SnapshotRows = client
        .query(sql, &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    rows.sort();
    Ok(rows)
}

fn in_isolated_budget(
    test_path: &str,
    body: impl std::future::Future<Output = Result<(), anyhow::Error>>,
) -> Result<(), anyhow::Error> {
    if cpu_budget::testing::isolated_budget(test_path).map_err(anyhow::Error::msg)?
        == cpu_budget::testing::Isolation::Parent
    {
        return Ok(());
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(body)
}

const RACE_TABLES: &str = "CREATE TABLE public.race_parent (id int, name text); CREATE TABLE public.race_child (id int, name text); INSERT INTO public.race_parent SELECT i, CASE WHEN i % 11 = 0 THEN NULL ELSE repeat(md5(i::text), 8) END FROM generate_series(1, 20000) i; INSERT INTO public.race_child SELECT i, 'child' FROM generate_series(100001, 100100) i; ANALYZE public.race_parent";

/// A child attached by `INHERIT` after the reader-count probe saw none, and
/// committed before the snapshot is taken, belongs to the snapshot: its rows
/// must be read, as the single-reader `SELECT` reads them.
#[test]
fn test_inherit_after_probe_snapshot_matches_postgres() -> Result<(), anyhow::Error> {
    in_isolated_budget(
        "postgres::replication::test_inherit_after_probe_snapshot_matches_postgres",
        async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client.batch_execute(RACE_TABLES).await?;
            let (probe_readers, rows) =
                snapshot_with_hooks(port, "public", "race_parent", |readers, probe| {
                    data_components::postgres_replication::bootstrap::SnapshotTestHooks {
                        after_probe: Some(probe_then_execute(
                            port,
                            readers,
                            probe,
                            "ALTER TABLE public.race_child INHERIT public.race_parent",
                        )),
                        before_scans: None,
                    }
                })
                .await?;
            assert!(
                probe_readers > 1,
                "the probe must choose parallel readers, got {probe_readers}"
            );
            let expected = source_rows(&client, "SELECT id, name FROM public.race_parent").await?;
            assert_eq!(
                expected.len(),
                20_100,
                "the source reads the attached child's rows"
            );
            let rows = rows.map_err(anyhow::Error::msg)?;
            assert_eq!(rows.len(), expected.len(), "snapshot row count");
            assert_eq!(
                rows, expected,
                "snapshot must match the source rows, including the attached child's"
            );
            Ok(())
        },
    )
}

/// A child attached after the probe sends the load to the single `SELECT`. A
/// rewrite of that child (here an `ALTER` adding a column with a volatile
/// default) must not make the child's rows vanish from the snapshot: the child
/// is locked before the snapshot is taken, so the rewrite waits for the load.
#[test]
fn test_child_rewrite_during_snapshot_matches_postgres() -> Result<(), anyhow::Error> {
    in_isolated_budget(
        "postgres::replication::test_child_rewrite_during_snapshot_matches_postgres",
        async {
            use std::sync::atomic::{AtomicBool, Ordering};
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client.batch_execute(RACE_TABLES).await?;
            let rewrite: Arc<tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>> =
                Arc::default();
            let rewrite_blocked = Arc::new(AtomicBool::new(false));
            let before_scans: data_components::postgres_replication::bootstrap::SnapshotHook = {
                let rewrite = Arc::clone(&rewrite);
                let rewrite_blocked = Arc::clone(&rewrite_blocked);
                Arc::new(move || {
                    let rewrite = Arc::clone(&rewrite);
                    let rewrite_blocked = Arc::clone(&rewrite_blocked);
                    Box::pin(async move {
                        // Start the rewrite on its own connection, then return
                        // once it has either committed or is waiting on a lock.
                        let handle = tokio::spawn(async move {
                            let client = common::connect(port)
                                .await
                                .expect("connect for the rewrite");
                            client.batch_execute(
                                "ALTER TABLE public.race_child ADD COLUMN z int DEFAULT (random() * 10)::int"
                            ).await.expect("rewrite the child");
                        });
                        let watcher = common::connect(port)
                            .await
                            .expect("connect to watch the rewrite");
                        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
                        loop {
                            if handle.is_finished() {
                                break;
                            }
                            let waiting: i64 = watcher.query_one(
                                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'ALTER TABLE public.race_child%'",
                                &[],
                            ).await.expect("read pg_stat_activity").get(0);
                            if waiting > 0 {
                                rewrite_blocked.store(true, Ordering::Release);
                                break;
                            }
                            assert!(
                                tokio::time::Instant::now() < deadline,
                                "the rewrite neither committed nor waited on a lock"
                            );
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        *rewrite.lock().await = Some(handle);
                    })
                })
            };
            let (probe_readers, rows) =
                snapshot_with_hooks(port, "public", "race_parent", |readers, probe| {
                    data_components::postgres_replication::bootstrap::SnapshotTestHooks {
                        after_probe: Some(probe_then_execute(
                            port,
                            readers,
                            probe,
                            "ALTER TABLE public.race_child INHERIT public.race_parent",
                        )),
                        before_scans: Some(before_scans),
                    }
                })
                .await?;
            if let Some(handle) = rewrite.lock().await.take() {
                handle.await?;
            }
            assert!(
                probe_readers > 1,
                "the probe must choose parallel readers, got {probe_readers}"
            );
            let expected = source_rows(&client, "SELECT id, name FROM public.race_parent").await?;
            assert_eq!(
                expected.len(),
                20_100,
                "the source reads the attached child's rows"
            );
            let rows = rows.map_err(anyhow::Error::msg)?;
            assert_eq!(rows.len(), expected.len(), "snapshot row count");
            assert_eq!(
                rows, expected,
                "snapshot must match the source rows, including the rewritten child's"
            );
            assert!(
                rewrite_blocked.load(Ordering::Acquire),
                "the rewrite must wait for the snapshot's lock on the child"
            );
            Ok(())
        },
    )
}

/// Swapping schema names after the snapshot is taken must not send the
/// parallel readers to another table's pages: the load fails instead.
#[test]
fn test_schema_swap_during_parallel_snapshot_fails_closed() -> Result<(), anyhow::Error> {
    in_isolated_budget(
        "postgres::replication::test_schema_swap_during_parallel_snapshot_fails_closed",
        async {
            let container = common::start_postgres_docker_container().await?;
            let port = container.host_port(5432)?;
            let client = common::connect(port).await?;
            client.batch_execute(
                "CREATE SCHEMA swap_a; CREATE SCHEMA swap_b; CREATE TABLE swap_a.t (id int, name text); CREATE TABLE swap_b.t (id int, name text); INSERT INTO swap_a.t SELECT i, repeat(md5(i::text), 8) FROM generate_series(1, 20000) i; INSERT INTO swap_b.t SELECT i, 'replacement' FROM generate_series(900001, 920000) i; ANALYZE swap_a.t; ANALYZE swap_b.t"
            ).await?;
            let (probe_readers, rows) = snapshot_with_hooks(port, "swap_a", "t", |readers, probe| {
                data_components::postgres_replication::bootstrap::SnapshotTestHooks {
                    after_probe: None,
                    before_scans: Some(probe_then_execute(port, readers, probe,
                        "ALTER SCHEMA swap_a RENAME TO swap_old; ALTER SCHEMA swap_b RENAME TO swap_a")),
                }
            }).await?;
            assert!(
                probe_readers > 1,
                "the snapshot must use parallel readers, got {probe_readers}"
            );
            match rows {
                Ok(rows) => panic!(
                    "the snapshot must fail after the schema swap, but returned {} rows ({} from the replacement table)",
                    rows.len(),
                    rows.iter()
                        .filter(|(_, name)| name.as_deref() == Some("replacement"))
                        .count()
                ),
                Err(error) => assert!(
                    error.contains("the name now refers to a different table"),
                    "unexpected error: {error}"
                ),
            }
            Ok(())
        },
    )
}
