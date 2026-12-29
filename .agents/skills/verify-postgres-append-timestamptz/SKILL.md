---
name: verify-postgres-append-timestamptz
description: Check that a PostgreSQL append refresh compares an indexed timestamptz column as a bare instant, so the refresh uses the index and returns the same rows as psql, including when the server TimeZone is not UTC. Use after changing the PostgreSQL unparser dialect, TimestampFilterConvert, or append-refresh time filters.
---

# Verify PostgreSQL append refresh on a timestamptz column

A `refresh_mode: append` dataset with `time_column` set to a `timestamptz`
column must send PostgreSQL a predicate the column's B-tree index can serve.
Wrapping the column (`"ts" AT TIME ZONE 'UTC'`) turns the instant into a
zone-less timestamp and forces a sequential scan. The bound must stay an
instant with an explicit offset (`CAST('…+00:00' AS TIMESTAMP WITH TIME ZONE)`),
so a session `TimeZone` other than UTC cannot move it.

Keep the harness outside the repository. Needs Docker, `psql`, `curl`, and a
`spiced` built from the tree under test.

## Setup

```bash
docker run -d --name pg-append-tz -e POSTGRES_PASSWORD=spice -p 55432:5432 \
  postgres:18 -c log_statement=all -c log_min_duration_statement=0
# wait until pg_isready
PGPASSWORD=spice psql -h 127.0.0.1 -p 55432 -U postgres -d postgres <<'SQL'
CREATE TABLE events (
  id bigint PRIMARY KEY,
  ts timestamptz NOT NULL,
  payload text NOT NULL
);
INSERT INTO events (id, ts, payload)
SELECT g, timestamptz '2026-01-01 00:00:00+00' + (g || ' seconds')::interval, 'row-' || g
FROM generate_series(1, 200010) AS g;
CREATE INDEX events_ts_idx ON events (ts);
ANALYZE events;
SQL
```

Spicepod, in a scratch directory:

```yaml
version: v1
kind: Spicepod
name: append-tz
datasets:
  - from: postgres:public.events
    name: events
    params:
      pg_host: 127.0.0.1
      pg_port: 55432
      pg_user: postgres
      pg_pass: spice
      pg_db: postgres
      pg_sslmode: disable
    time_column: ts
    time_format: timestamptz
    acceleration:
      enabled: true
      engine: cayenne
      mode: memory
      refresh_mode: append
      refresh_check_interval: 1h
```

## Run

1. Start `spiced` in that directory and wait until `GET /v1/ready` returns `ready`.
2. `SELECT count(*) FROM events` through `POST /v1/sql` must equal the `psql` count (200010 after the seed).
3. Insert rows newer than `max(ts)`, then `POST /v1/datasets/events/acceleration/refresh`.
4. Read the refresh statement from `docker logs` (`log_statement=all`).
5. `EXPLAIN (ANALYZE, BUFFERS)` that statement in `psql`.
6. Compare the refresh row count Spice loaded with the `psql` count of the same predicate, and the accelerated `count(*)` with `psql`.
7. Also `EXPLAIN (ANALYZE, BUFFERS)` the same bound with `OR "ts" IS NULL`, the append filter that also reads a NULL time. Allow `ts` to be NULL and insert a few NULL rows first, then compare that predicate's `psql` count with the rows the plan returns.
8. Repeat steps 1–7 after `ALTER DATABASE postgres SET TimeZone = 'Asia/Seoul'`, with a new `spiced` so its pool opens sessions in that zone.

## Pass

- The refresh SQL compares the bare column to a `TIMESTAMP WITH TIME ZONE` literal whose text carries `+00:00`. It does not contain `AT TIME ZONE` on the column, and it does not cast the bound to `TIMESTAMP` without time zone.
- `EXPLAIN (ANALYZE)` shows an Index Scan or Bitmap scan on `events_ts_idx`, with an `Index Cond` on `ts`.
- The `OR "ts" IS NULL` form uses a BitmapOr of index scans on `events_ts_idx`, one for the comparison and one for `ts IS NULL`.
- Rows loaded by the refresh, the predicate count in `psql`, and the accelerated count all match. The `OR "ts" IS NULL` predicate count includes the NULL rows.
- The same holds with server `TimeZone = 'Asia/Seoul'`.

A trunk build fails the SQL and plan checks: the statement is shaped like `"ts" AT TIME ZONE 'UTC' > CAST('…+00:00' AS TIMESTAMP)` and `EXPLAIN` shows a Seq Scan.
