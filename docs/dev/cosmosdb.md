# Azure Cosmos DB (NoSQL / Core SQL) Data Connector

Status: **RC** — read-only scan with RC-level connection resilience.

## Configuration

```yaml
datasets:
  - from: cosmosdb:mydb.mycontainer
    name: my_table
    params:
      # Option A — connection string (takes precedence)
      cosmosdb_connection_string: ${secrets:cosmosdb_conn}

      # Option B — explicit endpoint + key
      cosmosdb_account_endpoint: https://my-account.documents.azure.com:443/
      cosmosdb_account_key: ${secrets:cosmosdb_key}

      # Optional: override database (otherwise taken from `from:` path)
      cosmosdb_database: mydb
      # Optional: custom Cosmos SQL query (defaults to `SELECT * FROM c`)
      query: SELECT * FROM c
      # Optional: sample size for schema inference (default 100)
      schema_infer_max_records: "100"

      # Optional resilience tuning (defaults shown)
      max_concurrent_requests: "4"
      http_max_retries: "3"
      backoff_method: exponential   # or "fibonacci"
      disable_on_permanent_error: "true"
```

The dataset path accepts `database.container`, `database/container`, or just
`container` when `cosmosdb_database` is set explicitly.

## Authentication

Key-based authentication only, via either a full Cosmos DB connection string
or an explicit `AccountEndpoint` + `AccountKey` pair. Microsoft Entra ID /
managed identity support is tracked as a post-RC enhancement.

## What's supported

- Read-only (`SELECT`) scans via Cosmos SQL.
- Cross-partition query by default.
- Arrow schema inferred from a sample of documents (system fields
  `_rid`, `_self`, `_etag`, `_attachments`, `_ts` are stripped). A type
  declared in `columns[*].type` applies where the sample does not show the
  field's type: a field, array element or object property that is null in the
  whole sample, or whole numbers declared as `Float64`. A field that no sampled
  document contains needs a wider `schema_infer_max_records`.
- Standard Spice acceleration (DuckDB / SQLite / Arrow in-memory) on top of
  the connector.
- Connection resilience: per-account concurrency semaphore, bounded retries
  with configurable backoff, `Retry-After` / `x-ms-retry-after-ms` handling,
  permanent-error (401/403/404) detection that latches the connector disabled.
- `inflight_operations` metric gauge, exported via the runtime metrics
  endpoint for dashboards. This gauge is scoped per dataset connector
  instance, not as an account-wide aggregate across all datasets using the
  same Cosmos account endpoint.
- `unsupported_type_action` plumbing — all-null sampled fields (inferred as
  `DataType::Null`) are warn-and-dropped by default.

## JSON → Arrow type mapping

Cosmos stores documents as JSON. The connector samples up to
`schema_infer_max_records` documents and hands them to Arrow's JSON inference:

| Cosmos / JSON value         | Arrow data type | Notes                                                                                                                                                       |
| --------------------------- | --------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"abc"`                     | `Utf8`          |                                                                                                                                                             |
| integer (`42`, `-7`, ...)   | `Int64`         | JSON numbers without fractional part infer as `Int64`; widens to `Float64` if any sampled doc contains a decimal or the column is declared `Float64`. A decimal outside the sample is otherwise an error. |
| floating (`3.14`, `1.0e9`)  | `Float64`       |                                                                                                                                                             |
| `true` / `false`            | `Boolean`       |                                                                                                                                                             |
| object `{ ... }`            | `Struct`        | Nested objects are preserved as structs.                                                                                                                    |
| array `[ ... ]`             | `List`          | The element type is inferred from the first non-null item; heterogeneous arrays may surface as `Utf8` or require a wider sample to disambiguate.            |
| all-null in sample          | `Null`          | Warn-dropped by default (`unsupported_type_action=warn`). Set `unsupported_type_action=string` to coerce to `Utf8`, declare the column's type, or widen the sample so real values appear. |
| System fields (`_rid`, ...) | stripped        | Never appear in the dataset schema.                                                                                                                         |

Cosmos does not emit `Date`, `Time`, `Timestamp`, `Decimal`, or `Binary`
natively — they round-trip as strings and should be handled with `CAST` at
query time.

## RC exceptions

Per `docs/criteria/connectors/rc.md` row 66, the following tracks are
intentionally out-of-scope for this connector's RC:

| Criterion         | Status | Reason                                                                                      |
| ----------------- | ------ | ------------------------------------------------------------------------------------------- |
| TPC-H / TPC-DS    | ➖      | Cosmos DB's SQL surface does not cover TPC workloads; exempt per the per-connector matrix.  |
| Federation        | ➖      | Cosmos SQL does not support joins across containers. Projections and filters are pushed down; see below. |
| Data Correctness  | ➖      | No TPC harness, so no correctness diff against a native CLI. Push-down is diffed against local evaluation by `crates/runtime/tests/cosmosdb/pushdown_roundtrip.rs` on the Linux emulator. |
| Streaming         | ➖      | No change-feed support yet; `RefreshMode::Changes` is not wired.                            |
| Schema Inference  | ☑️     | Inferred from a sample of documents — Cosmos DB has no native schema.                       |

## Push-down

With the default `query` (`SELECT * FROM c`), a scan asks Cosmos DB only for what
the query needs:

- **Projection**: only the columns the query reads are selected, as
  `c["name"]`, so any property name is expressible.
- **Filters**: comparisons, `IN`, `BETWEEN`, `IS [NOT] NULL`, a `LIKE 'prefix%'`
  and `DataFusion`'s own `starts_with` become a `WHERE` clause with parameters.
  Every condition selects a superset of the rows its filter keeps, and
  `DataFusion` filters them again. Documents are decoded by `arrow-json`, which
  reads a numeric string into an integer column and fails on a fraction or a
  value of another type, so each comparison is guarded by the JSON type it
  applies to (`IS_STRING`, `IS_NUMBER`, `IS_BOOL`) and keeps any value the column
  cannot hold, which then fails the query as it would unfiltered. A document a
  condition excludes is not read, so a value in it that another column cannot
  hold does not fail the query. The guards also
  keep a condition from depending on how null and undefined properties compare,
  where the emulator and the service disagree. A string range is pushed only
  against an ASCII bound, where UTF-16 and UTF-8 ordering agree, and an integer
  comparison only against a bound within ±2^53, which a JSON number (a double)
  holds exactly.
- **Limit**: reading stops once the limit is reached.

A custom `query` is run as written, and its filters are applied locally.

## What's not yet supported (post-RC tracking)

- Push-down with a custom `query`.
- `ORDER BY`, `TOP` and aggregate push-down: cross-partition queries through the
  gateway serve only projections and filters.
- Reading one logical partition for an equality on the partition key. The
  condition keeps a partition key of another JSON type, so that it fails the
  query as it would unfiltered, and such a key lies in another logical
  partition.
- Write (`INSERT` / `UPDATE` / `DELETE`).
- Change feed streaming (`RefreshMode::Changes`).
- Microsoft Entra ID / managed identity authentication.

## Resilience parameters

These parameters satisfy the "Connection Resilience" section of
`docs/criteria/connectors/rc.md`.

| Parameter                    | Default       | Description                                                                                             |
| ---------------------------- | ------------- | ------------------------------------------------------------------------------------------------------- |
| `max_concurrent_requests`    | `4`           | Upper bound on in-flight requests per account endpoint. Shared across datasets targeting the same account. |
| `http_max_retries`           | `3`           | Maximum retries for transient errors (429, 5xx, network).                                               |
| `backoff_method`             | `exponential` | Backoff strategy: `exponential` (500ms × 2ⁿ, capped 30s) or `fibonacci` (500ms × Fₙ, capped 30s).        |
| `disable_on_permanent_error` | `true`        | Latch the connector disabled on 401/403/404 to avoid a thundering herd of failed requests.              |

Retries honor both the standard `Retry-After` header and the Cosmos-specific
`x-ms-retry-after-ms` header. The effective delay is `max(retry_after, backoff)`.

**Retry scope:** `http_max_retries` / `backoff_method` apply to the schema
inference pass that runs at dataset registration, and to each page a scan
reads. A page yields its documents only once all of it has arrived, so a scan
resumes at the failed page's continuation token without repeating a row, and
each page has its own retries. Statuses 408, 410, 429, 449 and 5xx and broken
connections are retried; any other error surfaces at once. The permanent-error
latch (`disable_on_permanent_error`) applies on both paths, so a 401/403/404
from any request disables the connector account-wide.

The `inflight_operations` metric is automatically registered and reports the
current number of Cosmos requests holding a concurrency permit.

## Integration tests

Unit-level coverage lives in `crates/data_components/src/cosmosdb/` (32 tests
at time of RC) and `crates/runtime/src/dataconnector/cosmosdb.rs`.

End-to-end tests against a live Cosmos account live at
`crates/runtime/tests/cosmosdb/`. Live tests are `#[ignore]`'d by default;
set `COSMOSDB_CONNECTION_STRING` (or `COSMOSDB_ACCOUNT_ENDPOINT` + `COSMOSDB_ACCOUNT_KEY`),
optionally `COSMOSDB_INTEGRATION_DATABASE` / `COSMOSDB_INTEGRATION_CONTAINER`,
then run:

```bash
cargo test --features cosmosdb -p runtime --test integration -- --ignored cosmosdb_live
```

The Azure Cosmos emulator image (`mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator`)
is not used in CI — its 3+ GB size and 3–5 minute cold-start exceeds the
shared runner's budgets. A future `cosmosdb-emulator` feature flag can add
on-demand emulator tests.

## Feature flag

Built into the default `spiced` distribution; also available as the
`cosmosdb` Cargo feature for custom builds:

```bash
SPICED_CUSTOM_FEATURES="cosmosdb" make build-spiced
```

## Cookbook recipe

See [`examples/cosmosdb-connector/`](../../examples/cosmosdb-connector/) for
a copy-pasteable Spicepod that connects to Cosmos DB.
