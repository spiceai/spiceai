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

# Re-render a saved result
cargo run -p otlp-logs-bench -- show results-20261208-e97c439b.json

# Compare two saved runs side by side
cargo run -p otlp-logs-bench -- compare results-20261208-e97c439b.json results-20261209-abc12345.json
```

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

`--flight-endpoint` takes a comma-separated list, such as the per-pod DNS names of a headless Service (`sink-0.sink-headless:50051,sink-1.sink-headless:50051`). Each endpoint gets `--grpc-conns` channels and an equal share of the offered rate and of the ingest workers (`--ingest-workers` is rounded up to a multiple of the endpoint count). Freshness probes write to the first endpoint. The ingest metrics (`*_rows_total`, `*_raw_bytes_total`, `*_ingest_errors_total`, `*_ingest_duration_ms`) carry an `endpoint` attribute with the address as given, and `headline.json` `endpoints` lists the workers and the acknowledged rows, raw bytes, requests and errors for each endpoint. `*_tb_per_day_total` is `*_tb_per_day_per_unit` × `--units`.
