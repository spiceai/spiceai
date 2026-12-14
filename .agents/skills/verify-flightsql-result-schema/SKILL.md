---
name: verify-flightsql-result-schema
description: Prove, against a running `spiced`, that the schema Flight SQL `GetFlightInfo` advertises equals the schema of the `DoGet` stream, for prepared statements with bound parameters and for plain statements, using Python ADBC (which rejects a mismatch with "endpoint 0 returned inconsistent schema"). Use when changing a table function or `TableProvider` schema (`vector_search`, `text_search`, `rrf`), Flight SQL prepared-statement planning, parameter binding, or result-schema derivation in `crates/runtime/src/flight/`.
---

# Verify Flight SQL result schemas

ADBC (Go and Python) and every SDK built on it compare the schema in `FlightInfo` with the
schema of the stream and fail the query when they differ, nullability included. gospice's
plain `Sql` path and HTTP `/v1/sql` do not check, so a mismatch passes there and fails only
through ADBC. Integration tests (`crates/runtime-http/tests/flight/prepared_statements.rs`,
`crates/runtime-http/tests/models/vector_search_flight_schema.rs`) pin known shapes; this skill
proves the contract against a real `spiced` the way a client sees it.

## Setup

```bash
uv venv /tmp/flightsql-verify && uv pip install --python /tmp/flightsql-verify/bin/python \
  adbc-driver-flightsql adbc-driver-manager pyarrow
```

## Run

Start `spiced` with a Spicepod that has the tables the cases read. For search,
`helpers/search-spicepod.yaml` loads the public TPC-H `supplier` table with full-text search
and `model2vec` embeddings (no credentials; needs network for the S3 data and the model):

```bash
mkdir -p /tmp/fsv && cp .agents/skills/verify-flightsql-result-schema/helpers/search-spicepod.yaml /tmp/fsv/spicepod.yaml
(cd /tmp/fsv && spiced --http 127.0.0.1:18090 --flight 127.0.0.1:18050 --metrics 127.0.0.1:19090 &)
until curl -sf 127.0.0.1:18090/v1/ready; do sleep 1; done
/tmp/flightsql-verify/bin/python .agents/skills/verify-flightsql-result-schema/helpers/check_result_schema.py \
  grpc://127.0.0.1:18050 .agents/skills/verify-flightsql-result-schema/helpers/search-cases.json
```

`check_result_schema.py <uri> <cases.json>` runs each case through ADBC: with `params` it
prepares, binds and executes (`CommandPreparedStatementQuery`); without, it runs a plain
statement (`CommandStatementQuery`). It prints `OK rows=<n> schema=...` or `ERR <message>`
per case and exits non-zero if any case errors or returns a row count other than `rows`.
Stop the `spiced` you started by its pid.

## Expected

| case (helpers/search-cases.json) | expected |
|---|---|
| `vector_search(supplier, $1, 3)` projecting `_score`, `$1` bound | `OK rows=3`, `_score: double` |
| `vector_search(supplier, '<text>', 3) WHERE s_nationkey = $1` projecting `_score` | `OK rows=3` |
| `vector_search(supplier, '<text>', 3)` projecting `_score`, no parameters | `OK rows=3` |
| `vector_search(supplier, $1, 3)` without `_score` | `OK rows=3` |
| `text_search(supplier, $1, s_comment, 3)` projecting `_score` | `OK rows=3` |
| `rrf(vector_search(...$1...), text_search(...$2...))` projecting `_fused_score` | `OK` |

An `ERR ... endpoint 0 returned inconsistent schema` line names the field whose type or
nullability differs between the two schemas.

## Proof

Run the helper against the `spiced` built before the change and the one after, with the same
cases, and keep both outputs. Add a case to the JSON for each new query shape you touch.
