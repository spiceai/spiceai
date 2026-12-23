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
//! `CAST('...' AS TIMESTAMP)` therefore moves by the zone's offset on a session
//! that is not in UTC. Each query below must return the rows `PostgreSQL` itself
//! returns for the same instants:
//!
//! - `ev_fed` is federated, so the filter is unparsed into the scan SQL;
//! - `ev_fb` keeps one day in Cayenne and falls back to the source for a query
//!   the window answers with zero rows, with `now()` already folded into the
//!   literal it pushes down;
//! - the rows `ev_fb` loads are selected by the refresh window, whose filter casts
//!   the column to UTC and compares it with an instant.
//!
//! Two things make the scan SQL right, and each has a check of its own:
//!
//! - every session of the connection pool is in UTC, whatever the database's
//!   default is. The scan SQL holds a bound as the time in UTC, and reads a
//!   `timestamptz` column with `date_trunc` and casts, so it counts other rows on a
//!   session in another zone. `session_zone` reads the pool's own `TimeZone`;
//! - a time in a named zone is sent as SQL over the instant, with the zone's
//!   offsets as `DataFusion` has them, never as `AT TIME ZONE` with the zone's name.

use std::{collections::HashMap, sync::Arc, time::Duration};

use app::AppBuilder;
use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, TimeUnit};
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
              LATERAL (SELECT TIMESTAMPTZ '2026-11-01T03:30:00Z' + make_interval(hours => g)) s(t);
     -- The `TimeZone` of whichever session reads it.
     CREATE OR REPLACE VIEW session_zone AS SELECT 1::bigint AS id, current_setting('TimeZone') AS zone;";

fn dataset(port: usize, name: &str) -> Dataset {
    dataset_in(port, DATABASE, "events", name)
}

/// The dataset `name`, reading `table` of `database`.
fn dataset_in(port: usize, database: &str, table: &str, name: &str) -> Dataset {
    let mut ds = Dataset::new(format!("postgres:public.{table}"), name.to_string());
    ds.params = Some(Params::from_string_map(
        get_pg_params(port)
            .into_iter()
            .map(|(k, v)| (k, v.expose_secret().to_string()))
            .chain([("pg_db".to_string(), database.to_string())])
            .collect::<HashMap<String, String>>(),
    ));
    ds
}

/// A session of this test's own in `database`, which the connection pool does not pin
/// to UTC.
async fn connect(port: u16, database: &str) -> Result<tokio_postgres::Client, anyhow::Error> {
    let (client, connection) = tokio_postgres::Config::new()
        .host("localhost")
        .port(port)
        .user("postgres")
        .password(common::PG_PASSWORD)
        .dbname(database)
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
            let client = connect(u16::try_from(port)?, DATABASE).await?;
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
                .with_dataset(dataset_in(port, DATABASE, "session_zone", "session_zone"))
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
                // The refresh window's comparison, for a `timestamptz` and a `timestamp`
                // column.
                (
                    "ev_fed",
                    format!("ts AT TIME ZONE 'UTC' > TIMESTAMPTZ '{bound}'"),
                    format!("ts > TIMESTAMPTZ '{bound}'"),
                ),
                (
                    "ev_fed",
                    format!("nts AT TIME ZONE 'UTC' > TIMESTAMPTZ '{bound}'"),
                    format!("nts > TIMESTAMP '{naive_bound}'"),
                ),
                // A bound with an offset, which `PostgreSQL` drops when the text is cast to a
                // `timestamp`. Beside a zone-less column, `DataFusion` reads the bound as its
                // time in UTC.
                (
                    "ev_fed",
                    format!("ts < TIMESTAMPTZ '{naive_bound}+09:00'"),
                    format!("ts < TIMESTAMPTZ '{naive_bound}+09:00'"),
                ),
                (
                    "ev_fed",
                    format!("nts < TIMESTAMPTZ '{naive_bound}+09:00'"),
                    format!("nts < TIMESTAMPTZ '{naive_bound}+09:00' AT TIME ZONE 'UTC'"),
                ),
                (
                    "ev_fed",
                    format!(
                        "ts BETWEEN '{naive_day}+09:00' AND TIMESTAMPTZ '{naive_bound}-05:00'"
                    ),
                    format!(
                        "ts BETWEEN TIMESTAMPTZ '{naive_day}+09:00' AND TIMESTAMPTZ '{naive_bound}-05:00'"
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
            let loaded = common::single_count(&run_query(&rt, "SELECT count(*) FROM ev_fb").await?)?;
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

            // The pool's sessions are in UTC, and this test's own session is not.
            let own_zone: String = client
                .query_one("SELECT zone FROM session_zone", &[])
                .await?
                .get(0);
            assert_eq!(own_zone, TIME_ZONE, "the view must report the session that reads it");
            let pool_zone = run_query(&rt, "SELECT zone FROM session_zone").await?;
            let pool_zone = pool_zone
                .iter()
                .find(|batch| batch.num_rows() > 0)
                .map(|batch| arrow::compute::cast(batch.column(0), &DataType::Utf8))
                .transpose()?
                .ok_or_else(|| anyhow::anyhow!("session_zone returned no rows"))?;
            let pool_zone = pool_zone
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| anyhow::anyhow!("zone is not text"))?
                .value(0)
                .to_string();
            if pool_zone != "UTC" {
                failures.push(format!(
                    "a session of the connection pool is in {pool_zone}, not UTC"
                ));
            }

            // The bound reaches `PostgreSQL`, as the time in UTC.
            let plan = run_query(
                &rt,
                &format!("EXPLAIN SELECT count(*) FROM ev_fed WHERE ts < TIMESTAMPTZ '{bound}'"),
            )
            .await?;
            let sql = pushed_down_sql(&plan)?;
            let utc_bound = format!("'{}'", naive_bound.replace('T', " "));
            if !(sql.contains("\"ts\" <") && sql.contains(&utc_bound)) {
                failures.push(format!("the bound {utc_bound} was not pushed down: {sql}"));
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
            // A day in another zone does too, as the instant moved by the zone's offsets,
            // which go as a table of `DataFusion`'s own. The zone's name does not.
            let plan = run_query(
                &rt,
                &format!("EXPLAIN SELECT count(*) FROM ev_fed WHERE {seoul_day}"),
            )
            .await?;
            let sql = pushed_down_sql(&plan)?;
            if !(sql.contains("timezone(make_interval(") && sql.contains("width_bucket(")) {
                failures.push(format!("a day in {TIME_ZONE} was not pushed down as offsets: {sql}"));
            }
            if sql.contains(TIME_ZONE) {
                failures.push(format!("a day in {TIME_ZONE} was pushed down by the zone's name: {sql}"));
            }

            // The scan SQL of the refresh window's comparison is written for a session in
            // UTC: run there by this test, it counts what `PostgreSQL` counts for the
            // instant.
            let utc_session = connect(u16::try_from(port)?, DATABASE).await?;
            utc_session.batch_execute("SET timezone TO 'UTC'").await?;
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
                if !sql.contains(" > ") {
                    failures.push(format!("WHERE {spice_filter} was not pushed down: {sql}"));
                }
                let expected =
                    postgres_count(&client, &format!("SELECT count(*) FROM events WHERE {pg_filter}"))
                        .await?;
                let on_a_utc_session =
                    postgres_count(&utc_session, &format!("SELECT count(*) FROM ({sql}) AS pushed"))
                        .await?;
                if expected == 0 {
                    failures.push(format!(
                        "{pg_filter}: PostgreSQL counted no rows, so the case proves nothing"
                    ));
                }
                if on_a_utc_session != expected {
                    failures.push(format!(
                        "WHERE {spice_filter} pushed down as `{sql}` counts {on_a_utc_session} rows on a session in UTC, PostgreSQL {expected}"
                    ));
                }
            }

            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n"));
            Ok(())
        })
        .await
}

/// The database of [`a_timestamp_is_read_exactly_or_refused`].
const RANGE_DATABASE: &str = "timestamp_range";

/// The ids below 10 are inside the range a nanosecond timestamp holds, 1 and 2 on its
/// two ends. The ids from 10 are outside it, 10 and 11 by one microsecond.
const RANGE_SEED: &str = "DROP TABLE IF EXISTS instants;
     CREATE TABLE instants (id bigint PRIMARY KEY, ts timestamptz NOT NULL, nts timestamp NOT NULL);
     INSERT INTO instants VALUES
       (1, '1677-09-21 00:12:43.145225+00', '1677-09-21 00:12:43.145225'),
       (2, '2262-04-11 23:47:16.854775+00', '2262-04-11 23:47:16.854775'),
       (3, '1969-12-31 23:59:59.999999+00', '1969-12-31 23:59:59.999999'),
       (4, '1883-11-18 17:00:00+00', '1883-11-18 17:00:00'),
       (5, '1970-01-01 00:00:00+00', '1970-01-01 00:00:00'),
       (6, '2026-12-05 01:02:03.000004+00', '2026-12-05 01:02:03.000004'),
       (10, '1677-09-21 00:12:43.145224+00', '1677-09-21 00:12:43.145224'),
       (11, '2262-04-11 23:47:16.854776+00', '2262-04-11 23:47:16.854776'),
       (12, 'infinity', 'infinity'),
       (13, '-infinity', '-infinity'),
       (14, '0001-01-01 00:00:00+00', '0001-01-01 00:00:00');";

/// The values of [`RANGE_SEED`] that no nanosecond timestamp holds, as the error names
/// them.
const OUT_OF_RANGE: [(i64, &str); 5] = [
    (10, "1677-09-21 00:12:43.145224"),
    (11, "2262-04-11 23:47:16.854776"),
    (12, "infinity"),
    (13, "-infinity"),
    (14, "0001-01-01 00:00:00"),
];

/// The nanoseconds since 1970 of column `index`, which must be a nanosecond timestamp.
fn nanoseconds(batches: &[RecordBatch], index: usize) -> Result<Vec<i64>, anyhow::Error> {
    let mut nanoseconds = Vec::new();
    for batch in batches {
        let column = batch.column(index);
        anyhow::ensure!(
            matches!(
                column.data_type(),
                DataType::Timestamp(TimeUnit::Nanosecond, _)
            ),
            "column {index} is {}, not a nanosecond timestamp",
            column.data_type()
        );
        let values = arrow::compute::cast(column, &DataType::Int64)?;
        let values = values
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("the cast did not give Int64"))?;
        anyhow::ensure!(values.null_count() == 0, "column {index} is never NULL");
        nanoseconds.extend_from_slice(values.values());
    }
    Ok(nanoseconds)
}

/// `PostgreSQL` stores a timestamp as microseconds over a range some 64 times as wide
/// as a nanosecond timestamp's. A value inside the narrower range must arrive as the
/// instant `PostgreSQL` holds, on the two ends and before 1970 too; a value outside it
/// must fail the query with the column, the value and the range, never arrive as
/// another instant. The value is the user's data, not a fault of Spice, so the error
/// must not ask them to report a bug.
#[tokio::test]
async fn a_timestamp_is_read_exactly_or_refused() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (port, _container) = common::test_database().await?;
            let admin = common::connect(u16::try_from(port)?).await?;
            admin
                .batch_execute(&format!(
                    "DROP DATABASE IF EXISTS {RANGE_DATABASE} WITH (FORCE)"
                ))
                .await?;
            admin
                .batch_execute(&format!("CREATE DATABASE {RANGE_DATABASE}"))
                .await?;
            admin
                .batch_execute(&format!(
                    "ALTER DATABASE {RANGE_DATABASE} SET timezone TO '{TIME_ZONE}'"
                ))
                .await?;
            let client = connect(u16::try_from(port)?, RANGE_DATABASE).await?;
            client.batch_execute(RANGE_SEED).await?;

            register_test_connectors().await;
            let app = AppBuilder::new("postgres_timestamp_range")
                .with_dataset(dataset_in(port, RANGE_DATABASE, "instants", "instants"))
                .build();
            configure_test_datafusion();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            tokio::select! {
                () = tokio::time::sleep(Duration::from_mins(2)) => {
                    anyhow::bail!("Timed out waiting for the dataset to load");
                }
                () = Arc::clone(&rt).load_components() => {}
            }
            runtime_ready_check(&rt).await;

            // `PostgreSQL`'s own microseconds since 1970, which `extract` gives exactly.
            let expected = client
                .query(
                    "SELECT (extract(epoch FROM ts) * 1000000)::bigint, \
                            (extract(epoch FROM nts) * 1000000)::bigint \
                       FROM instants WHERE id < 10 ORDER BY id",
                    &[],
                )
                .await?;
            let expected_zoned: Vec<i64> = expected
                .iter()
                .map(|row| row.get::<_, i64>(0) * 1_000)
                .collect();
            let expected_local: Vec<i64> = expected
                .iter()
                .map(|row| row.get::<_, i64>(1) * 1_000)
                .collect();
            anyhow::ensure!(
                expected_zoned.first() == Some(&-9_223_372_036_854_775_000)
                    && expected_zoned.get(1) == Some(&9_223_372_036_854_775_000),
                "the first two rows must be the two ends of the range: {expected_zoned:?}"
            );

            let read = run_query(
                &rt,
                "SELECT ts, nts FROM instants WHERE id < 10 ORDER BY id",
            )
            .await?;
            assert_eq!(nanoseconds(&read, 0)?, expected_zoned, "ts");
            assert_eq!(nanoseconds(&read, 1)?, expected_local, "nts");

            let mut failures = Vec::new();
            for (id, value) in OUT_OF_RANGE {
                for (column, pg_type) in [("ts", "timestamptz"), ("nts", "timestamp")] {
                    let query = format!("SELECT {column} FROM instants WHERE id = {id}");
                    let expected = format!(
                        "Failed to read column '{column}': the {pg_type} {value} is outside \
                         1677-09-21 00:12:43.145225 to 2262-04-11 23:47:16.854775, the range of \
                         a nanosecond timestamp. Exclude the value with a filter, or read the \
                         column as text at the source."
                    );
                    match run_query(&rt, &query).await {
                        Ok(batches) => failures.push(format!(
                            "{query}: returned {:?}, expected an error",
                            nanoseconds(&batches, 0)
                        )),
                        Err(error) => {
                            let error = format!("{error:#}");
                            if !error.contains(&expected) || error.contains("Report a bug") {
                                failures.push(format!(
                                    "{query}: failed with `{error}`, expected `{expected}`"
                                ));
                            }
                        }
                    }
                }
            }

            anyhow::ensure!(failures.is_empty(), "{}", failures.join("\n"));
            Ok(())
        })
        .await
}

/// The database of [`a_typed_constant_that_only_postgres_reads_is_never_sent`].
const UNREAD_DATABASE: &str = "timestamptz_unread_text";

/// 48 rows, one an hour from 2026-03-04 00:30 UTC.
const UNREAD_SEED: &str = "DROP TABLE IF EXISTS hours;
     CREATE TABLE hours (id bigint PRIMARY KEY, ts timestamptz NOT NULL);
     INSERT INTO hours
       SELECT g, TIMESTAMPTZ '2026-03-04 00:30:00+00' + make_interval(hours => g)
         FROM generate_series(0, 47) g;";

/// Time text that `PostgreSQL` reads and `DataFusion` does not, each with an offset or a
/// zone abbreviation that `PostgreSQL` applies.
const UNREAD_TEXT: [&str; 4] = [
    "2026-03-05 12:00:00 AM +09:00",
    "2026-03-05 00:00:00 PST",
    "Mar 5 2026 00:00:00 +09:00",
    "20260305T000000+0900",
];

/// Every `id` that `sql` returns from `PostgreSQL`.
async fn postgres_ids(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Result<Vec<i64>, anyhow::Error> {
    Ok(client
        .query(sql, &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect())
}

/// `DataFusion` types `TIMESTAMPTZ '...'` and `CAST('...' AS TIMESTAMP WITH TIME ZONE)` as
/// a timestamp without a zone, so the SQL for `PostgreSQL` can only cast the text to
/// `TIMESTAMP`, which drops an offset the text holds. Text that `DataFusion` reads goes
/// as the UTC time it names. Text that only `PostgreSQL` reads is not sent: the query
/// fails as it does on accelerated data, and never returns the rows of another bound.
#[tokio::test]
async fn a_typed_constant_that_only_postgres_reads_is_never_sent() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            let (port, _container) = common::test_database().await?;
            let admin = common::connect(u16::try_from(port)?).await?;
            admin
                .batch_execute(&format!(
                    "DROP DATABASE IF EXISTS {UNREAD_DATABASE} WITH (FORCE)"
                ))
                .await?;
            admin
                .batch_execute(&format!("CREATE DATABASE {UNREAD_DATABASE}"))
                .await?;
            admin
                .batch_execute(&format!(
                    "ALTER DATABASE {UNREAD_DATABASE} SET timezone TO '{TIME_ZONE}'"
                ))
                .await?;
            let client = connect(u16::try_from(port)?, UNREAD_DATABASE).await?;
            client.batch_execute(UNREAD_SEED).await?;
            // The answers of `PostgreSQL` below must not depend on the server's zone.
            client.batch_execute("SET timezone TO 'UTC'").await?;

            let mut local = dataset_in(port, UNREAD_DATABASE, "hours", "hours_local");
            local.acceleration = Some(Acceleration {
                enabled: true,
                engine: Some("cayenne".to_string()),
                refresh_mode: Some(RefreshMode::Full),
                ..Acceleration::default()
            });

            register_test_connectors().await;
            let app = AppBuilder::new("postgres_timestamptz_unread_text")
                .with_dataset(dataset_in(port, UNREAD_DATABASE, "hours", "hours"))
                .with_dataset(local)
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
            for text in UNREAD_TEXT {
                // From `PostgreSQL` alone: the offset in the text decides the rows, so a
                // cast to `TIMESTAMP`, which drops it, names other rows.
                let instant =
                    postgres_ids(&client, &format!("SELECT id FROM hours WHERE ts < TIMESTAMPTZ '{text}' ORDER BY id")).await?;
                let dropped =
                    postgres_ids(&client, &format!("SELECT id FROM hours WHERE ts < CAST('{text}' AS TIMESTAMP) ORDER BY id")).await?;
                anyhow::ensure!(
                    instant != dropped && !instant.is_empty() && !dropped.is_empty(),
                    "'{text}' must name different rows with and without its offset: {} and {}",
                    instant.len(),
                    dropped.len()
                );

                for constant in [
                    format!("TIMESTAMPTZ '{text}'"),
                    format!("CAST('{text}' AS TIMESTAMP WITH TIME ZONE)"),
                    format!("TIMESTAMP '{text}'"),
                ] {
                    let federated =
                        run_query(&rt, &format!("SELECT id FROM hours WHERE ts < {constant} ORDER BY id")).await;
                    let accelerated = run_query(
                        &rt,
                        &format!("SELECT id FROM hours_local WHERE ts < {constant} ORDER BY id"),
                    )
                    .await;
                    // `DataFusion` itself decides what the accelerated rows are, and it
                    // cannot read the text.
                    let Err(expected) = accelerated else {
                        anyhow::bail!("DataFusion now reads {constant}: move it to the constants that are sent");
                    };
                    match federated {
                        Ok(batches) => failures.push(format!(
                            "ts < {constant} returned {} rows from PostgreSQL, where the accelerated dataset fails with: {expected}",
                            ids(&batches)?.len()
                        )),
                        Err(e) => {
                            let (e, expected) = (e.to_string(), expected.to_string());
                            if e != expected.replace("hours_local", "hours") {
                                failures.push(format!(
                                    "ts < {constant} fails with another error than on the accelerated dataset:\n    federated:   {e}\n    accelerated: {expected}"
                                ));
                            }
                        }
                    }
                }

                // Without a type the text is compared as the column's type, and `PostgreSQL`
                // reads it with its offset.
                let untyped = format!("SELECT id FROM hours WHERE ts < '{text}' ORDER BY id");
                match run_query(&rt, &untyped).await.and_then(|batches| ids(&batches)) {
                    Ok(rows) if rows == instant => {}
                    Ok(rows) => failures.push(format!(
                        "{untyped} returned {} rows, PostgreSQL returns {}",
                        rows.len(),
                        instant.len()
                    )),
                    Err(e) => failures.push(format!("{untyped} failed: {e}")),
                }
            }

            // `infinity` holds no offset to drop, and `PostgreSQL` alone reads it.
            for (condition, fragment) in [
                ("ts < TIMESTAMPTZ 'infinity'", "infinity"),
                ("ts > TIMESTAMP '-infinity'", "-infinity"),
                ("ts < 'infinity'", "infinity"),
            ] {
                let sql = format!("SELECT id FROM hours WHERE {condition} ORDER BY id");
                let expected = postgres_ids(&client, &sql).await?;
                anyhow::ensure!(expected.len() == 48, "{condition} is every row");
                match run_query(&rt, &sql).await.and_then(|batches| ids(&batches)) {
                    Ok(rows) if rows == expected => {}
                    Ok(rows) => failures.push(format!(
                        "{sql} returned {} rows, PostgreSQL returns {}",
                        rows.len(),
                        expected.len()
                    )),
                    Err(e) => failures.push(format!("{sql} failed: {e}")),
                }
                let plan = run_query(&rt, &format!("EXPLAIN {sql}")).await?;
                let sent = pushed_down_sql(&plan)?;
                if !sent.contains(fragment) {
                    failures.push(format!("{condition} is not in the SQL for PostgreSQL: {sent}"));
                }
            }

            rt.shutdown().await;
            anyhow::ensure!(
                failures.is_empty(),
                "{} failures:\n{}",
                failures.len(),
                failures.join("\n")
            );
            Ok(())
        })
        .await
}
