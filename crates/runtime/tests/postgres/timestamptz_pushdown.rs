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

//! Filters on a `timestamptz` column, read through Spice from a `PostgreSQL`
//! database whose sessions default to a zone east of UTC.
//!
//! `DataFusion` compares instants; `PostgreSQL` compares a `timestamptz` with a
//! `timestamp` in the session `TimeZone`. A bound written as
//! `CAST('...+00:00' AS TIMESTAMP)` therefore moves by the zone's offset on any
//! server not at UTC, which is where CI's servers run. Each count below must equal
//! what `PostgreSQL` itself returns for the same instant:
//!
//! - `ev_fed` is federated, so the filter is unparsed into the scan SQL;
//! - `ev_fb` keeps one day in Cayenne and falls back to the source for a query
//!   the window answers with zero rows, with `now()` already folded into the
//!   literal it pushes down;
//! - the rows `ev_fb` loads are selected by the refresh window, whose filter casts
//!   the column to UTC. On a `timestamptz` column the dialect writes that cast as
//!   `CAST(ts AS TIMESTAMP WITH TIME ZONE)`, which keeps the instant, so the window
//!   does not depend on the session `TimeZone`;
//! - a `date_trunc` on the column, and a comparison of the column cast to UTC with a
//!   zone-less bound, are unparsed into `ev_fed`'s scan SQL, where `PostgreSQL` reads
//!   the column in the session `TimeZone` and `DataFusion` in UTC, so they rely on the
//!   connection pool setting every session's `TimeZone` to UTC;
//! - the refresh window's comparison, as `ev_fed`'s scan writes it, has to count the
//!   same rows on a session that is not pinned, for a `timestamptz` and a `timestamp`
//!   column: the dialect writes both sides of it as instants.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use arrow::array::{Array, Int64Array};
use arrow::record_batch::RecordBatch;
use runtime::Runtime;
use secrecy::ExposeSecret;
use spicepod::{
    acceleration::{Acceleration, RefreshMode, ZeroResultsAction},
    component::dataset::{Dataset, TimeFormat},
    param::Params,
};

use crate::{
    configure_test_datafusion, init_tracing,
    postgres::common::{self, get_pg_params},
    utils::{
        pushed_down_sql, register_test_connectors, run_query, runtime_ready_check,
        test_request_context,
    },
};

/// The database the table lives in. Its sessions default to [`TIME_ZONE`].
const DATABASE: &str = "timestamptz_pushdown";

/// Nine hours east of UTC, with no daylight saving time.
const TIME_ZONE: &str = "Asia/Seoul";

/// 240 hourly rows over the last ten days, each half an hour off the hour so no
/// row sits on an hour-aligned bound or on the one-day window edge.
const SEED: &str = "DROP TABLE IF EXISTS events;
     CREATE TABLE events (id bigint PRIMARY KEY, ts timestamptz NOT NULL, nts timestamp NOT NULL);
     INSERT INTO events
       SELECT g, now() - make_interval(hours => g, mins => 30), \
              (now() - make_interval(hours => g, mins => 30)) AT TIME ZONE 'UTC'
         FROM generate_series(0, 239) g;
     -- Either side of the hour New York repeats when daylight saving ends.
     INSERT INTO events
       SELECT 1000 + g, t, t AT TIME ZONE 'UTC'
         FROM generate_series(0, 7) g,
              LATERAL (SELECT TIMESTAMPTZ '2026-11-01T03:30:00Z' + make_interval(hours => g)) s(t);";

fn dataset(port: usize, name: &str) -> Dataset {
    let mut ds = Dataset::new("postgres:public.events".to_string(), name.to_string());
    ds.params = Some(Params::from_string_map(
        get_pg_params(port)
            .into_iter()
            .map(|(k, v)| (k, v.expose_secret().to_string()))
            .chain([("pg_db".to_string(), DATABASE.to_string())])
            .collect::<HashMap<String, String>>(),
    ));
    ds
}

async fn connect(port: u16) -> Result<tokio_postgres::Client, anyhow::Error> {
    let (client, connection) = tokio_postgres::Config::new()
        .host("localhost")
        .port(port)
        .user("postgres")
        .password(common::PG_PASSWORD)
        .dbname(DATABASE)
        .connect(tokio_postgres::NoTls)
        .await?;
    tokio::spawn(async move {
        let _: Result<(), tokio_postgres::Error> = connection.await;
    });
    Ok(client)
}

async fn postgres_count(client: &tokio_postgres::Client, sql: &str) -> Result<i64, anyhow::Error> {
    Ok(client.query_one(sql, &[]).await?.get(0))
}

fn single_count(batches: &[RecordBatch]) -> Result<i64, anyhow::Error> {
    let batch = batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .ok_or_else(|| anyhow::anyhow!("no rows"))?;
    let counts = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("count(*) is not Int64"))?;
    anyhow::ensure!(
        counts.len() == 1 && !counts.is_null(0),
        "expected one count"
    );
    Ok(counts.value(0))
}

/// Every `id` in `batches`, in order.
fn ids(batches: &[RecordBatch]) -> Result<Vec<i64>, anyhow::Error> {
    let mut ids = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("id is not Int64"))?;
        anyhow::ensure!(column.null_count() == 0, "id is never NULL");
        ids.extend_from_slice(column.values());
    }
    Ok(ids)
}

#[tokio::test]
async fn timestamptz_filters_match_postgres_on_a_non_utc_server() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (port, _container) = common::test_database().await?;
            let admin = common::connect(u16::try_from(port)?).await?;
            admin
                .batch_execute(&format!("DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)"))
                .await?;
            admin.batch_execute(&format!("CREATE DATABASE {DATABASE}")).await?;
            admin
                .batch_execute(&format!("ALTER DATABASE {DATABASE} SET timezone TO '{TIME_ZONE}'"))
                .await?;
            let client = connect(u16::try_from(port)?).await?;
            let zone: String = client.query_one("SHOW timezone", &[]).await?.get(0);
            assert_eq!(zone, TIME_ZONE, "the source must default to a non-UTC zone");
            client.batch_execute(SEED).await?;

            // An hour-aligned instant two days back, written as UTC.
            let bound: String = client
                .query_one(
                    "SELECT to_char(date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '2 days', \
                     'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')",
                    &[],
                )
                .await?
                .get(0);
            // A UTC midnight three days back. All 24 hourly rows of that UTC day are
            // in the table.
            let day: String = client
                .query_one(
                    "SELECT to_char(date_trunc('day', now() AT TIME ZONE 'UTC') - interval '3 days', \
                     'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')",
                    &[],
                )
                .await?
                .get(0);

            let mut ev_fb = dataset(port, "ev_fb");
            ev_fb.time_column = Some("ts".to_string());
            ev_fb.time_format = Some(TimeFormat::Timestamptz);
            ev_fb.acceleration = Some(Acceleration {
                enabled: true,
                engine: Some("cayenne".to_string()),
                refresh_mode: Some(RefreshMode::Full),
                refresh_data_window: Some("1d".to_string()),
                on_zero_results: ZeroResultsAction::UseSource,
                ..Acceleration::default()
            });

            register_test_connectors().await;
            let app = AppBuilder::new("postgres_timestamptz_pushdown")
                .with_dataset(dataset(port, "ev_fed"))
                .with_dataset(ev_fb)
                .build();
            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            tokio::select! {
                () = tokio::time::sleep(Duration::from_mins(2)) => {
                    anyhow::bail!("Timed out waiting for the datasets to load");
                }
                () = Arc::clone(&rt).load_components() => {}
            }
            runtime_ready_check(&rt).await;

            let mut failures = Vec::new();
            let naive_bound = bound.trim_end_matches('Z');
            let naive_day = day.trim_end_matches('Z');
            let seoul_day = format!(
                "date_trunc('day', ts AT TIME ZONE '{TIME_ZONE}') = TIMESTAMP '{naive_day}'"
            );
            let pg_seoul_day = format!(
                "ts >= TIMESTAMPTZ '{naive_day}+09:00' AND ts < TIMESTAMPTZ '{naive_day}+09:00' + INTERVAL '24 hours'"
            );
            let cases = [
                (
                    "ev_fed",
                    format!("ts < TIMESTAMPTZ '{bound}'"),
                    format!("ts < TIMESTAMPTZ '{bound}'"),
                ),
                (
                    "ev_fb",
                    format!("ts < TIMESTAMPTZ '{bound}'"),
                    format!("ts < TIMESTAMPTZ '{bound}'"),
                ),
                (
                    "ev_fb",
                    "ts < now() - INTERVAL '2 days'".to_string(),
                    "ts < now() - INTERVAL '2 days'".to_string(),
                ),
                // A `timestamp without time zone` column keeps a naive bound.
                (
                    "ev_fed",
                    format!("nts < TIMESTAMP '{}'", bound.trim_end_matches('Z')),
                    format!("nts < TIMESTAMP '{}'", bound.trim_end_matches('Z')),
                ),
                // `PostgreSQL` counts the half-open UTC day, which no session zone moves.
                (
                    "ev_fed",
                    format!("date_trunc('day', ts) = TIMESTAMPTZ '{day}'"),
                    format!(
                        "ts >= TIMESTAMPTZ '{day}' AND ts < TIMESTAMPTZ '{day}' + INTERVAL '24 hours'"
                    ),
                ),
                // The column cast to UTC, read as a wall-clock time.
                (
                    "ev_fed",
                    format!("ts AT TIME ZONE 'UTC' < TIMESTAMP '{naive_bound}'"),
                    format!("ts < TIMESTAMPTZ '{bound}'"),
                ),
                (
                    "ev_fed",
                    format!("date_trunc('day', ts AT TIME ZONE 'UTC') = TIMESTAMP '{naive_day}'"),
                    format!(
                        "ts >= TIMESTAMPTZ '{day}' AND ts < TIMESTAMPTZ '{day}' + INTERVAL '24 hours'"
                    ),
                ),
                // A bound that names its zone instead of an offset.
                (
                    "ev_fed",
                    format!("ts < TIMESTAMPTZ '{naive_bound} Asia/Kolkata'"),
                    format!("ts < TIMESTAMPTZ '{naive_bound}+05:30'"),
                ),
                // `AT TIME ZONE` reads the zone-less time the plan holds for the text.
                (
                    "ev_fed",
                    format!("ts < TIMESTAMPTZ '{bound}' AT TIME ZONE '{TIME_ZONE}'"),
                    format!("ts < TIMESTAMPTZ '{naive_bound}+09:00'"),
                ),
                // Bare text is a wall-clock time in the zone, and `PostgreSQL` would take it for
                // a `timestamptz`.
                (
                    "ev_fed",
                    format!("ts < '{naive_bound}' AT TIME ZONE '{TIME_ZONE}'"),
                    format!("ts < TIMESTAMPTZ '{naive_bound}+09:00'"),
                ),
                // The seconds since 1970 depend on the instant, not on the zone's clock.
                (
                    "ev_fed",
                    format!(
                        "extract(epoch FROM ts AT TIME ZONE '{TIME_ZONE}') < extract(epoch FROM TIMESTAMP '{naive_bound}')"
                    ),
                    format!("ts < TIMESTAMPTZ '{bound}'"),
                ),
                // `PostgreSQL` reads this offset as nine hours west of UTC.
                (
                    "ev_fed",
                    format!("date_trunc('day', ts AT TIME ZONE '+09:00') = TIMESTAMP '{naive_day}'"),
                    pg_seoul_day.clone(),
                ),
                // Six hours later on the clock is not six hours later across the end of
                // daylight saving.
                (
                    "ev_fed",
                    "(ts AT TIME ZONE 'America/New_York') + INTERVAL '6 hours' < TIMESTAMP '2026-11-01 06:00:00'"
                        .to_string(),
                    "ts + INTERVAL '6 hours' < TIMESTAMPTZ '2026-11-01 06:00:00-05'".to_string(),
                ),
                // Wall-clock times and instants meet in a subquery and in a join key.
                (
                    "ev_fed",
                    format!("ts IN (SELECT ts AT TIME ZONE '{TIME_ZONE}' FROM ev_fed)"),
                    "true".to_string(),
                ),
                (
                    "ev_fed",
                    format!(
                        "id IN (SELECT a.id FROM (SELECT id, ts AT TIME ZONE '{TIME_ZONE}' AS x FROM ev_fed) a JOIN (SELECT ts AS x FROM ev_fed) b USING (x))"
                    ),
                    "true".to_string(),
                ),
                // A column cast to another zone, against a column that is an instant.
                (
                    "ev_fed",
                    format!("ts AT TIME ZONE '{TIME_ZONE}' = nts AT TIME ZONE 'UTC'"),
                    "ts = nts AT TIME ZONE 'UTC'".to_string(),
                ),
                // A zone-less column read in another zone is an instant in `PostgreSQL`, which
                // `date_trunc` would truncate in the session's zone.
                (
                    "ev_fed",
                    format!(
                        "date_trunc('day', nts AT TIME ZONE '{TIME_ZONE}') = TIMESTAMP '{naive_day}'"
                    ),
                    format!("date_trunc('day', nts) = TIMESTAMP '{naive_day}'"),
                ),
                // A day in another zone, whose bound the plan folds into that zone on the way
                // to `ev_fb`'s source.
                ("ev_fed", seoul_day.clone(), pg_seoul_day.clone()),
                ("ev_fb", seoul_day.clone(), pg_seoul_day),
            ];
            // Rows, not counts: every UTC day here holds as many rows as every Seoul day.
            for (table, spice_filter, pg_filter) in &cases {
                let spice = ids(
                    &run_query(
                        &rt,
                        &format!("SELECT id FROM {table} WHERE {spice_filter} ORDER BY id"),
                    )
                    .await?,
                )?;
                let expected: Vec<i64> = client
                    .query(
                        &format!("SELECT id FROM events WHERE {pg_filter} ORDER BY id"),
                        &[],
                    )
                    .await?
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                if expected.is_empty() {
                    failures.push(format!(
                        "{table} WHERE {spice_filter}: PostgreSQL returned no rows, so the case proves nothing"
                    ));
                }
                if spice != expected {
                    failures.push(format!(
                        "{table} WHERE {spice_filter}: Spice returned {} rows (id {:?} to {:?}), PostgreSQL {} (id {:?} to {:?})",
                        spice.len(), spice.first(), spice.last(),
                        expected.len(), expected.first(), expected.last(),
                    ));
                }
            }

            // The rows the one-day refresh window loaded into Cayenne.
            let loaded = single_count(&run_query(&rt, "SELECT count(*) FROM ev_fb").await?)?;
            let window = postgres_count(
                &client,
                "SELECT count(*) FROM events WHERE ts > now() - interval '1 day'",
            )
            .await?;
            if loaded != window {
                failures.push(format!(
                    "ev_fb loaded {loaded} rows for its one-day window, PostgreSQL holds {window}"
                ));
            }

            // The federated SQL names the bound as an instant.
            let plan = run_query(
                &rt,
                &format!("EXPLAIN SELECT count(*) FROM ev_fed WHERE ts < TIMESTAMPTZ '{bound}'"),
            )
            .await?;
            let sql = pushed_down_sql(&plan)?;
            if !sql.contains("AS TIMESTAMP WITH TIME ZONE)") {
                failures.push(format!("the pushed-down bound is not a timestamptz: {sql}"));
            }

            // `date_trunc` reaches `PostgreSQL`, so the session `TimeZone` decides it.
            let plan = run_query(
                &rt,
                &format!(
                    "EXPLAIN SELECT count(*) FROM ev_fed WHERE date_trunc('day', ts) = TIMESTAMPTZ '{day}'"
                ),
            )
            .await?;
            let sql = pushed_down_sql(&plan)?;
            if !sql.to_ascii_lowercase().contains("date_trunc") {
                failures.push(format!("date_trunc was not pushed down: {sql}"));
            }
            // A day in another zone does too: `PostgreSQL` truncates the wall-clock time
            // `AT TIME ZONE` gives it, as `DataFusion` does.
            let plan = run_query(
                &rt,
                &format!("EXPLAIN SELECT count(*) FROM ev_fed WHERE {seoul_day}"),
            )
            .await?;
            let sql = pushed_down_sql(&plan)?;
            if !sql.contains(&format!("AT TIME ZONE '{TIME_ZONE}'")) {
                failures.push(format!("a day in {TIME_ZONE} was not pushed down: {sql}"));
            }

            // The refresh window's comparison, `col AT TIME ZONE 'UTC' > <instant>`, as the
            // federated scan writes it, run on this test's own session. That session stays
            // in `Asia/Seoul`; the connection pool pins its own sessions to UTC, which would
            // hide SQL whose answer depends on the zone. `PostgreSQL`'s own count of the
            // window is the oracle.
            let window_cases = [
                (
                    format!("ts AT TIME ZONE 'UTC' > TIMESTAMPTZ '{bound}'"),
                    format!("ts > TIMESTAMPTZ '{bound}'"),
                ),
                (
                    format!("nts AT TIME ZONE 'UTC' > TIMESTAMPTZ '{bound}'"),
                    format!("nts > TIMESTAMP '{naive_bound}'"),
                ),
            ];
            for (spice_filter, pg_filter) in &window_cases {
                let plan = run_query(
                    &rt,
                    &format!("EXPLAIN SELECT id FROM ev_fed WHERE {spice_filter}"),
                )
                .await?;
                // The statement is the last field of a row of the plan's table.
                let sql = pushed_down_sql(&plan)?
                    .trim_end_matches(|c: char| c == '|' || c.is_whitespace())
                    .to_string();
                let expected =
                    postgres_count(&client, &format!("SELECT count(*) FROM events WHERE {pg_filter}"))
                        .await?;
                let on_this_session =
                    postgres_count(&client, &format!("SELECT count(*) FROM ({sql}) AS pushed"))
                        .await?;
                if expected == 0 {
                    failures.push(format!(
                        "{pg_filter}: PostgreSQL counted no rows, so the case proves nothing"
                    ));
                }
                if on_this_session != expected {
                    failures.push(format!(
                        "WHERE {spice_filter} pushed down as `{sql}` counts {on_this_session} rows on a session in {TIME_ZONE}, PostgreSQL {expected}"
                    ));
                }
            }

            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n"));
            Ok(())
        })
        .await
}
