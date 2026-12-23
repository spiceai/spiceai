# `otlp-metrics-bench`

OTLP metrics ingest and query benchmark against a running `spiced`.

Concurrent writers send OTLP/gRPC metric exports over a fixed set of synthetic series. Every point is a new `(time_unix_nano, series_hash)` key: the series are taken round-robin, and each pass over them advances one `--step-secs`. Even-numbered metrics are gauges and odd-numbered ones are cumulative sums. While the writers run, query clients run four families over HTTP `/v1/sql` with the results cache bypassed:

| Family | Query |
|---|---|
| `pk_point` | one point by `series_hash` and `time_unix_nano`; it must return exactly one row |
| `series_recent` | a series' 10 newest points |
| `metric_window` | count and mean of one metric over the last 15 minutes of series time |
| `service_rollup` | points per metric for one `service.name` over the same window |

When the writers stop, the run waits until the table holds exactly the acknowledged points, then checks that it holds one distinct `(time_unix_nano, series_hash)` key per acknowledged point. The check compares counts, not stored values. It then times `--quiet-queries` of each family on the quiet table. `--resend-per-mille` sends some acknowledged exports again unchanged, as a collector retry does, so a table with a primary key must still hold one row per point.

## Usage

Start `spiced` with a Spicepod whose `otel_metrics` dataset is a `sink:otel_metrics` with `params.otlp_metrics: all`, then:

```bash
cargo run --release -p otlp-metrics-bench -- \
  --writers 16 --series 50000 --points-per-export 2000 \
  --duration-secs 150 --out result.json
```

By default each writer sends its next export as soon as the last one returns, which measures the most the instance takes. `--rate` offers a fixed load in points per second instead: each export is sent when its points are due, and its latency counts from then, so an instance that falls behind shows it in the latencies.

Ingest stops after `--duration-secs`, or once `--max-points` distinct points are sent when that is sooner. Cap the points when comparing query latency across builds, so every run queries a table of the same size.

OTLP/gRPC is served on `spiced`'s Flight port (`--grpc`, default `http://127.0.0.1:50051`). `--http` (default `http://127.0.0.1:8090`) is the HTTP endpoint. Pin `spiced` and the benchmark to separate CPUs (`taskset`) when comparing builds.

## Output

The tool prints one line each for throughput, latency per family (writer exports, queries during ingest, and quiet queries) and the row check. It writes the same numbers to `--out` as JSON. Lines from one run (other latency lines omitted):

```text
throughput writers=16 series=50000 points_per_export=2000 exports=13424 failed_exports=0 resent_exports=0 rejected_points=0 acked_points=26848000 ingest_s=150.123 points_per_s=178839.6
latency label=export samples=13424 p99_ms=Some(551.507964) p999_ms=Some(2669.722999) max_ms=2692.136
latency label=quiet_pk_point samples=1000 p99_ms=Some(7.640444) p999_ms=None max_ms=11.133
rowcheck acked_points=26848000 stored_points=26848000 missing_pk_rows=0 drain_s=0.133 complete=true
```

A percentile is reported only when at least 10 samples lie beyond it (P99 needs 1,000 samples, P99.9 needs 10,000); otherwise it is `None`, and `max_ms` is the figure to read. Failed and timed-out exports are counted in `failed_exports`, and their points are not acknowledged. The process exits non-zero when the table does not hold exactly the acknowledged points, or a `pk_point` query misses its row.
