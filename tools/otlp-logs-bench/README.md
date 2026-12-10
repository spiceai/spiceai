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

- **Sources**: `github-actions` (GitHub Actions workflow logs across configured repositories, defaulting to public `spiceai/*` repos), `github-artifacts` (log files extracted from artifacts in `--artifacts-repo <owner/name>`), `spice-sql` (live rows from a Spice `/v1/sql` endpoint, excluding `cloud_replay`), and `local-files` (local `.log`/`.txt`/`.jsonl`/`.ndjson`/`.zst` files).
- **Sanitization**: tokens, AWS/Slack/Google/Azure/API keys, JWTs, URL userinfo credentials, `Authorization` / `X-API-Key` headers, single- and multi-line PEM private keys, signed URL parameters, inline/JSON secret assignments, and ANSI escapes are scrubbed before writing chunks. A corpus built from private repositories or internal environments can still contain internal metadata or PII and must never be committed or uploaded to public issues or PRs.
- **Queries**: replaying `--corpus` runs four SQL queries modeled on the Hippodrome log search categories (recent log fetch, multi-term count, exact trace lookup, and minute/service group-by histogram) using services and error tokens extracted from the corpus. Synthetic mode keeps the original Q1–Q4 definitions unchanged.

```bash
# Incrementally harvest real logs into a local corpus directory
cargo run --release -p otlp-logs-bench -- corpus harvest \
  --out ./log-corpus \
  --sources github-actions \
  --target-raw-mib 1024

# Inspect corpus chunks, compression ratio, and extracted query targets
cargo run --release -p otlp-logs-bench -- corpus inspect ./log-corpus

# Replay a harvested corpus (optionally pinned to a date for A/B runs)
cargo run --release -p otlp-logs-bench -- run \
  --spiced target/release/spiced \
  --corpus ./log-corpus \
  --corpus-max-date 2026-12-10 \
  --label real-corpus
```
