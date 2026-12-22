# `otlp-logs-bench`

Self-contained local testbed and benchmark harness for single-node and multi-node OTLP log ingestion into object-native Cayenne (`runtime.params.cayenne_vnext: enabled`).

## Scores

Every run outputs two unbounded numbers (higher is better, gated on zero lost rows and `< 1%` error rate) and writes full details to `results-<YYYYMMDD>-<sha>.json`:

- **`SCORE`**: weighted geometric mean of total cluster ingest throughput, export tail latency, query geomean latency (Q1–Q4), freshness lag, and S3 ops per 1M rows. Measures total system capacity.
- **`PER-CORE`**: same formula with throughput normalized per CPU core (`rows/s / total_cores`, `100` = `10k rows/s/core`). Separates real engine optimizations from adding more hardware.

| Component | Weight | `100` Reference |
|---|---:|---|
| Ingest Throughput (`SCORE` / `PER-CORE`) | 30% | `100k rows/s` / `10k rows/s/core` |
| Ingest Tail Latency | 20% | `250 ms` |
| Query & Search (Q1–Q4 geomean) | 25% | `200 ms` |
| Freshness Lag | 15% | `1,000 ms` |
| S3 Efficiency | 10% | `500 ops / 1M rows` |

An export that gets no reply within `--export-timeout-secs` (default 30, at least 1), from a writer or from the freshness probe, counts as failed and as `timed_out_exports`, and its sender reconnects, so a lost reply can't hang the run. The error rate is failed exports over all writer and probe exports. The server may still have stored a timed-out export's rows (`timed_out_rows`), so the exact row-count check can then fail; the invalid reason says when every node's surplus fits in those rows.

## Usage

```bash
# Preview the colored terminal scorecard
cargo run -p otlp-logs-bench -- preview

# Run a baseline benchmark (writes results-<YYYYMMDD>-<sha>.json)
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --label trunk-1node

# Cap CPU per node to test horizontal scaling on one machine
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --nodes 3 --cpu-per-node 4 --write-mode all-nodes

# Pass extra flags or switches to every spiced node (repeatable)
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --nodes 3 --write-mode all-nodes \
  --spiced-arg=--allow-insecure-connections

# Send HTTP/2 keepalive PINGs every 5 s, so an export whose connection stops
# answering fails with `Unavailable` within 25 s (5 s + a 20 s PING timeout)
# instead of holding its writer
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --nodes 3 --write-mode all-nodes --grpc-keepalive-secs 5 \
  --spiced-arg=--allow-insecure-connections

# Cap each node's query memory (`runtime.query.memory_limit`)
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --memory-limit 4GiB

# Re-render a saved result
cargo run -p otlp-logs-bench -- show results-20261208-e97c439b.json

# Compare two saved runs side by side
cargo run -p otlp-logs-bench -- compare results-20261208-e97c439b.json results-20261209-abc12345.json
```

A `run` result carries the `cayenne_compaction_*` metric deltas of the timed workload, summed over the nodes, and the scorecard lists them under `COMPACTION`. When a node's `/metrics` cannot be read before or after the workload, they are `not recorded` (`n/a` in `compare`), never `0`. A `--metrics` address passed with `--spiced-arg` is the one scraped; it needs `--nodes 1`, because every node gets the same flags.

## Real-Log Corpus

`otlp-logs-bench` can harvest real logs into sanitized, zstd-compressed OTLP protobuf chunks (`.otlp.zst`) with incremental watermarks, and replay them with timestamp restamping instead of synthetic log generation.

- **Sources**: `github-actions` (GitHub Actions workflow logs across configured repositories, defaulting to public `spiceai/*` repos), `github-artifacts` (log files extracted from artifacts in `--artifacts-repo <owner/name>`), `spice-sql` (live rows from a Spice `/v1/sql` endpoint, excluding `cloud_replay`), `local-files` (local `.log`/`.txt`/`.jsonl`/`.ndjson`/`.zst` files), and `cayenne-vnext` (direct read-only replica scan of an object-native Cayenne `runtime.state.location` in S3/RustFS or local storage; requires `--features cayenne`).
- **Sanitization**: tokens, AWS/Slack/Google/Azure/API keys, JWTs, URL userinfo credentials, `Authorization` / `X-API-Key` headers, single- and multi-line PEM private keys, signed URL parameters, inline/JSON secret assignments, and ANSI escapes are scrubbed before writing chunks. A corpus built from private repositories or internal environments can still contain internal metadata or PII and must never be committed or uploaded to public issues or PRs.
- **Queries**: replaying `--corpus` runs four SQL queries modeled on the Hippodrome log search categories (recent log fetch, multi-term count, exact trace lookup, and minute/service group-by histogram) using services and error tokens extracted from the corpus. Synthetic mode keeps the original Q1–Q4 definitions unchanged.

```bash
# Incrementally harvest real logs into a local corpus directory
cargo run --release -p otlp-logs-bench -- corpus harvest \
  --out ./log-corpus \
  --sources github-actions \
  --target-raw-mib 1024

# Harvest directly from an object-native Cayenne state location (read-only replica, requires --features cayenne)
cargo run --release -p otlp-logs-bench --features cayenne -- corpus harvest \
  --out ./log-corpus \
  --sources cayenne-vnext \
  --cayenne-state-location s3://log-ingest-query/state \
  --cayenne-s3-endpoint http://rustfs-svc.dataplatform.svc.cluster.local:9000 \
  --target-raw-mib 0

# Inspect corpus chunks, compression ratio, and extracted query targets
cargo run --release -p otlp-logs-bench -- corpus inspect ./log-corpus

# Replay a harvested corpus (optionally pinned to a date for A/B runs)
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --corpus ./log-corpus \
  --corpus-max-date 2026-12-10 \
  --label real-corpus
```

## Cluster Scenario (`scenario`)

`otlp-logs-bench scenario` drives an external Spice runtime with adaptive raw-MiB/s ramp steps followed by a sustained soak using real `.otlp.zst` corpus chunks from S3/RustFS or local disk, concurrent log-analytics SQL queries, end-to-end freshness probes, and periodic OTLP/HTTP protobuf metrics export. Passing `--tenants <N>` enables multi-tenant mode: each OTLP export batch and freshness probe stamps tenant identity onto the configured `--tenant-column` (default `scope_name`, via `ScopeLogs.scope.name`) using `--tenant-distribution` (`zipf` or `uniform`), scopes every SQL query and freshness probe to a single tenant, and verifies returned fetch rows for zero `cross_tenant_leaks`. On `SIGTERM`/`SIGINT`, it flushes final metrics with `cancelled=true`, writes `headline.json` and `summary.json`, and exits `130`.

```bash
otlp-logs-bench scenario \
  --flight-endpoint spice-sink:50051 \
  --http-endpoint http://spice-sink:8090 \
  --otel-metrics-endpoint http://otel-collector:4318/v1/metrics \
  --corpus-s3-endpoint http://rustfs:9000 \
  --corpus-s3-bucket log-corpus \
  --tenants 32 \
  --tenant-column scope_name \
  --tenant-distribution zipf \
  --headline-path /results/headline.json \
  --summary-path /results/summary.json
```

`--flight-endpoint` takes a comma-separated list, such as the per-pod DNS names of a headless Service (`sink-0.sink-headless:50051,sink-1.sink-headless:50051`). Each endpoint gets `--grpc-conns` channels and an equal share of the offered rate and of the ingest workers. At each ramp step the worker count grows to what the offered rate needs at `--max-ingest-p99-ms` per Export, with `--ingest-workers` as the minimum and 1024 as the maximum, rounded up to a multiple of the endpoint count. `--backfill-hours N` stamps each ingest frame into the current hour or one of the N-1 hours before it, picked by a hash of the frame's sequence number, so a run writes N hourly partitions, and `--ingest-time-shift-hours S` adds S hours to every ingest timestamp (negative values write into the past). Rows shifted into the future stay inside the queries' `now() - INTERVAL` windows until the clock passes them. Freshness probes keep current timestamps. Freshness probes write to the first endpoint. The ingest metrics (`*_rows_total`, `*_raw_bytes_total`, `*_ingest_errors_total`, `*_ingest_duration_ms`) carry an `endpoint` attribute with the address as given, and `headline.json` `endpoints` lists the workers and the acknowledged rows, raw bytes, requests and errors for each endpoint. `*_tb_per_day_total` is `*_tb_per_day_per_unit` × `--units`.

Each scenario freshness probe writes a marker and polls SQL with the time left in `--freshness-timeout-seconds`, measured from the start of the probe. Only a zero count triggers another poll after 150 ms. A failed request, an invalid count or a late reply fails the probe. Each completed probe logs `dur_ms` (total), `export_ms` (OTLP write), `sql_ms` (all SQL requests, excluding retry waits) and `polls` (SQL attempts) to stderr.

Each ramp step and the soak are judged by the same load gates: ingest error ratio at most `--max-ingest-error-ratio`, achieved rate at least `--min-achieved-ratio` of offered, dropped queries at most `--max-query-drop-ratio` of offered, and visible freshness probes at least `--min-freshness-coverage` of all probes run plus the scheduled times (every `--freshness-interval-seconds`) that passed while a failed probe ran. Ramp steps and the soak also gate on the ingest, query and freshness P99 limits. The soak offers `--soak-mib` (env `SCENARIO_SOAK_MIB`) when set, whatever the ramp found; otherwise the highest ramp step that passed. The soak also fails when the generator, not the server, limited it (`generator_bound`): it used at least 90% of the CPU it may use (`generator_cpu_cores` of `generator_cpu_available_cores`), or the soak rate needed more ingest workers than the pool has (it stops at 1024), those workers were inside Exports at least 95% of the soak, and the soak fell short of `--min-achieved-ratio` while its Exports stayed within the error-ratio and P99 limits; the soak rate is then not a valid server result. Busy workers with failing or slow Exports are a server result, which the server's gates judge. `ingest_in_flight_mean` is the mean number of Exports in flight. The soak result is `soak_passed` and `soak_breach_reason` in `summary.json`; it does not change the exit code.

`summary.json` `schema_version` 2 counts every Export, failed ones at their elapsed time, in `ingest_p99_ms` and `ingest_p999_ms`. Events count in the ramp step or soak window in which they complete, and events that complete while one phase is judged and the next is set up count in neither. A probe or Export that fails at its timeout early in the soak can belong to the step before it, so keep the soak many times longer than `--freshness-timeout-seconds` and the 30 s Export timeout. `ingest_stall_seconds` is the worker time spent in failed Exports and `ingest_stall_ratio` its share of the time all Exports took. `generator_saturated` is true when the ingest workers were inside Exports at least 95% of the time, so the generator sent less than the offered rate; below the 1024-worker limit, workers are sized for `--max-ingest-p99-ms`, so that means Exports took longer than that budget. The soak gates also fail when the run was cancelled, when no SQL query succeeded, or when any query in the run returned another tenant's rows. `ingest_error_kinds` and `query_error_kinds` count each error kind, which is the gRPC code or HTTP status with the root cause, and give its first and last offset in seconds from scenario start (`soak_start_offset_seconds` marks the soak). `timeseries.jsonl` beside `summary.json` (or `--timeseries-path`, env `TIMESERIES_PATH`) has one JSON row per minute and per phase boundary with that interval's rates, errors, stall, drops, freshness probes (visible, failed and skipped) and P99s.

`--verify-rows` (env `SCENARIO_VERIFY_ROWS`) counts `otel_logs` rows before the first Export and after the last, and fails the soak unless the table gained every row the run's Exports acknowledged. `extra_rows` reports rows beyond those: failed Exports that landed, or duplicates. Exports in flight when the run stops finish first, and the count repeats for up to `--verify-rows-wait-seconds` (default 60) until the acknowledged rows are visible. The result is `row_check` in `summary.json` and a `ROW CHECK:` line on stderr. Both counts skip rows stamped more than five minutes before the earliest timestamp this run writes (replayed rows, shifted and backfilled, or freshness probes at the current time when they run), so retention of older rows does not change them; `--verify-rows-where` (env `SCENARIO_VERIFY_ROWS_WHERE`) adds an SQL predicate that leaves out other writers' rows, for example `scope_name LIKE 'tenant-%'` with `--tenants`. The predicate must keep freshness and search probe rows, which the acknowledged count includes. Rows a server rejects in an OTLP partial success are not acknowledged. A cancelled run skips the count after it. `row_check.count_sql` is the count both sides ran, so a harness can run it again after a restart.

`--search-table <table>` (env `SCENARIO_SEARCH_TABLE`) measures full-text search of the logs, on `otel_logs` itself or on a copy of it with a full-text index on `body`:

- **Queries**: the query mix adds the `search` family, a quarter of it: `text_search(<table>, '<term>', limit => 100)` for corpus terms, alone or with a service, over the last hour. Like log fetches, they return rows, so `--tenants` runs check each row's tenant.
- **Search probes**: every `--search-probe-interval-seconds` (default 3, `0` turns them off) a probe writes one row to the first flight endpoint, with a `body` of `search-probe <token>` and a token of lowercase letters unique to the run and the probe. From its acknowledgement it polls each `--search-http-endpoint` (env `SCENARIO_SEARCH_HTTP_ENDPOINT`, comma-separated, such as each pod of a headless Service; default `--http-endpoint`) with two independent queries, each every 250 ms at first and up to every second as it waits longer: SQL for the row by its `body`, and `text_search` for its token. A probe that `text_search` does not find within `--search-probe-timeout-seconds` (default 60) is missed, and so is an answer that arrives after it. Probes overlap, so a slow index does not thin out the samples. A probe counts in the phase it starts in, and a soak probe is polled only when its timeout, which runs from the write's acknowledgement, ends inside the soak, so each one runs under soak load; the soak's last timeout therefore goes unsampled, and `search_probes_not_started` counts the probes it skipped; a probe row the server rejects counts in `search_probe_write_errors`, not as a miss. SQL seeing the row while `text_search` misses it means the row is stored but not indexed. With `--tenants`, probes carry a tenant like freshness probes, and `--verify-rows` counts their rows.
- **Results**: `summary.json` `search_probes` has, for each endpoint, the soak's probes, `found`, `missed`, `sql_missed`, the SQL and `text_search` probe queries that failed or timed out (`sql_query_errors`, `search_query_errors`), and the P99, P99.9 and maximum milliseconds until `text_search` found a probe (`search_*`) and until SQL saw it (`sql_*`). A missed probe counts as slower than every find, so a percentile that falls among the misses, and the maximum once any probe missed, are `null` (printed `> timeout`); `search_probe_write_errors` counts probes whose write failed. A P99.9 needs at least 10,000 probes. The OTLP metrics `log_ingest_query_search_freshness_ms` and `log_ingest_query_search_probe_sql_visible_ms` (histograms) and `log_ingest_query_search_probes_total`, `*_search_probe_misses_total` and `*_search_probe_query_errors_total` (also by `query`: `sql` or `text_search`) carry `phase` and `endpoint`; `*_search_probe_write_errors_total` carries `phase`. Search results do not gate the soak.

```bash
otlp-logs-bench scenario \
  --flight-endpoint sink-0.sink-headless:50051,sink-1.sink-headless:50051 \
  --http-endpoint http://sink:8090 \
  --search-table otel_logs_fts \
  --search-http-endpoint http://sink-0.sink-headless:8090,http://sink-1.sink-headless:8090
```

## Read-Only Benchmark (`read-bench`)

`otlp-logs-bench read-bench` measures object-native Cayenne reads of the `log-ingest-query` query mix (`SCENARIO_QUERY_MIX`, 12 queries) on a static `otel_logs` snapshot, with no ingestion while it measures. It needs Docker (for `RustFS`) and the `aws` CLI; CPU profiles need macOS `sample`. `SIGINT` or `SIGTERM` stops `spiced` and removes the `RustFS` container; when Docker cannot remove it, a warning gives the command that does. The container is named for `--data-dir`, so Docker refuses a second server on the same files.

- **`populate`** writes the snapshot once into `--data-dir`: a `RustFS` bucket bind-mounted from `<data-dir>/rustfs`, filled through one `spiced` with the scenario's `otel_logs` sink (`cayenne_vnext: enabled`, `mode: file`, `refresh_mode: append`, `partition_by: date_trunc('hour', timestamp)`, `cayenne_cluster_by: scope_name`, results cache off; no retention, no primary key, no other datasets). It replays a harvested corpus (`--corpus-dir`) until at least `--target-raw-mib` raw bytes are acknowledged (a record's body, severity text and attributes, as the scenario counts raw bytes; the encoded requests are smaller), stamping each frame with a Zipf-picked tenant (`tenant-01`..) in `scope_name` and a timestamp spread evenly over the `--hours` whole hours before the current hour, so the snapshot has exactly that many hourly partitions. It then waits until every acknowledged row is visible and no data file is written for `--settle-quiet-secs`, and stops `spiced`. A data-file write is a PUT or DELETE of a `.vortex` key, or a `.vortex` key that a `DeleteObjects` request names. It reopens the snapshot `--reopen-cycles` times (default 1) with the same settings, waiting for quiet again each time, and records the data files each reopen wrote, since a restarted writer may compact again. Finally it reopens with background compaction off (`cayenne_compaction_background_interval_ms: 0`) to take an inventory into `<data-dir>/snapshot.json`: row counts per tenant checked against the generator's ledger, `MAX(timestamp)`, severity mix, rows matching each queried term for the first and the sixteenth tenant, live files per hourly partition, and `.vortex` object sizes. The inventory reopen must write no data file.
- **Time anchor.** The queries filter on `now() - INTERVAL ...`. Every query replaces `now()` with `arrow_cast(<MAX(timestamp) in ns>, '<type of now()>')`, so the snapshot stays reusable. `populate` checks that the anchor equals `MAX(timestamp)` (no row above it, at least one at it). It records whether each `now()` query and its anchored copy have the same logical plan once literals are masked, and `report` lists the ones that differ; physical plans can differ because `now()` is later than `MAX(timestamp)` and prunes to fewer files. A corpus with a service or term that contains `now()` is rejected, because the replacement would rewrite it.
- **`run`** measures one storage arm against the snapshot, with background compaction off so the files read stay the snapshot's files, starting a new `RustFS` container on the same directory and a counting S3 proxy (`--s3-latency`, default `20ms` per request):
  - An arm starts only when the bucket holds the data files `populate` left (their count and sizes, from the inventory).
  - `--tenants` defaults to the two tenants the inventory covers. A tenant without rows in the snapshot, or a `--queries` or `--profile` name the mix does not have, is rejected before anything starts.
  - `--arm cold-s3`: `cayenne_warm_tier_mb: 0`.
  - `--arm warm-nvme`: a warm tier in the arm's working directory (`--warm-tier-mb`). A pre-warm pass runs every query once, then `spiced` restarts and the warm tier's resident bytes are recorded before and after. The arm fails when `--warm-tier-mb` is 0, when the warm tier holds nothing after the pre-warm pass or its resident bytes still change 300 s after it, and when a `spiced` it starts for a timed phase reports no warm-tier capacity or an empty warm tier.
  - Phases: `first` runs each query once on a freshly started `spiced` (memory caches empty; `--cold-restart-each`), `repeat` runs it `--runs` times after `--warmup` untimed runs on `--concurrency` clients. P99 is reported only from 1,000 runs and P99.9 from 10,000. A failed run ranks as slower than every answer, so a percentile that falls among the failures is not reported, and the report shows each query's failed runs.
  - `--rotating-runs <N>` adds a phase on a freshly started `spiced` with no warm-up: `N` queries that rotate through Zipf-picked tenants that have rows in the snapshot (drawn apart from the order the tenants were written in), the queries of the mix, and the vocabulary.
  - For each measurement it records `/metrics` deltas (`cayenne_read_bytes` by tier, `state_store_read_bytes_total`, `state_store_request_duration_ms` count, `cayenne_scan_files_listed_total`/`_pruned_total`), proxy request counts split into data files and other objects, and a digest of the answer. Afterwards it captures `EXPLAIN ANALYZE` for `--explain-tenant` and, with `--profile <query,...>`, a macOS `sample` profile of each named query running in a loop.
  - An arm that writes or deletes a data file fails after it saves its results, and the report marks it.
- **`report`** renders the snapshot inventory, a table per arm, the answer digests compared across arms and phases, and the queries ranked by mix weight × latency, as Markdown. Results carry the SHA-256 of their snapshot's `snapshot.json`: the report rejects results of another snapshot, and names results that carry none. It compares only answers to the same SQL, and lists the `ORDER BY` queries whose rows match in another order.

```bash
otlp-logs-bench corpus harvest --out ./log-corpus --sources github-actions --target-raw-mib 1024

otlp-logs-bench read-bench populate --spiced target/release/spiced \
  --data-dir ./read-bench --corpus-dir ./log-corpus --target-raw-mib 8192

otlp-logs-bench read-bench run --spiced target/release/spiced --data-dir ./read-bench \
  --arm cold-s3 --segment-cache-mb 256 --runs 1000 --out ./results/cold-s3.json
otlp-logs-bench read-bench run --spiced target/release/spiced --data-dir ./read-bench \
  --arm warm-nvme --segment-cache-mb 256 --runs 1000 \
  --profile count_term_hi,fetch_recent_top100,groupby_top20_service --out ./results/warm-nvme.json

otlp-logs-bench read-bench report --data-dir ./read-bench ./results/cold-s3.json ./results/warm-nvme.json
```

The snapshot directory and results stay out of the repository.
