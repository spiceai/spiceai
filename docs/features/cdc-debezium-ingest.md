# Debezium CDC Ingest (push, no Kafka)

Spice supports a **dual-path** CDC model:

| Path | When to use |
|------|-------------|
| **Native CDC** | Postgres WAL, MySQL binlog, MongoDB change streams, DynamoDB Streams — Spice captures directly from the database |
| **Debezium push ingest** | Any database with a Debezium source plugin — the plugin streams change events **directly into Spice** (JSON or Avro). **No Kafka required** |

This document covers the second path: `from: cdc:…` + `POST /v1/datasets/{name}/cdc`.

## Architecture

```
  OLTP (Oracle, SQL Server, Postgres, …)
           │
           ▼
  Debezium source plugin
  (Server / Embedded Engine)
           │  HTTP POST  (JSON or Avro)
           ▼
  spiced  POST /v1/datasets/{name}/cdc
           │  decode → ChangeBatch
           ▼
  acceleration (Cayenne)
```

Kafka is optional. If you already run Debezium → Kafka, continue using `from: debezium:…`. For greenfield multi-source capture without a bus, use this push path.

## Spicepod configuration

```yaml
datasets:
  - from: cdc:orders
    name: orders
    columns:
      - name: id
        type: int64
      - name: customer_id
        type: int64
      - name: amount
        type: float64
    acceleration:
      enabled: true
      engine: cayenne
      mode: file
      refresh_mode: changes
      primary_key: id
      on_conflict:
        id: upsert
    params:
      # Avro only — Confluent Schema Registry base URL
      # schema_registry_url: https://schema-registry:8081
      # Or embed the Avro schema for raw (non-Confluent) bodies:
      # avro_schema: |
      #   { "type": "record", "name": "Envelope", ... }
```

### Requirements

- `acceleration.enabled: true`
- `refresh_mode: changes`
- Declared `columns` with types (schema cannot be peeked from a bus)
- `primary_key` + `on_conflict` upsert

## HTTP API

```http
POST /v1/datasets/{name}/cdc
Content-Type: application/json
# or application/vnd.debezium+json
# or application/avro / application/vnd.debezium+avro
```

### JSON body shapes

- Single change event (schemaless or with embedded `schema`)
- JSON array of events
- Newline-delimited JSON (NDJSON)

Example create:

```json
{
  "before": null,
  "after": { "id": 1, "customer_id": 9, "amount": 12.5 },
  "source": { "connector": "oracle", "ts_ms": 1710000000000 },
  "op": "c",
  "ts_ms": 1710000000000
}
```

`op` values: `c` create, `u` update, `d` delete, `r` snapshot read, `t` truncate. Message events (`m`) change no row: they are skipped, and a request that carries only them returns `200` with `applied: 0`.

### Column types and JSON values

A value is stored only when it has a JSON type its declared column is read from. Spice does not convert between JSON types: it does not parse a number from a string, read `0` or `1` as a boolean, or round a number to an integer. The one string a number column reads is the name of a float that is not finite, because JSON has no number for it.

| Declared column type | JSON value |
|----------------------|------------|
| `utf8`, `text` | A string |
| `int16`, `int32`, `int64` | An integer within the range of the type; `2.0` and `1e3` are not integers |
| `float32`, `float64` | A number. An integer is accepted when the column holds it exactly (every integer up to 2^53 in magnitude for `float64`, 2^24 for `float32`), or when it is the digits the float prints as, such as `1234567890123456800`. An integer written beyond the 64-bit range is read as a floating-point number and takes the nearest value. The strings `"NaN"`, `"Infinity"` and `"-Infinity"`, which is how Kafka Connect's JSON converter writes a float that is not finite, are stored as those values. Every other string is refused, including other spellings such as `"nan"` or `"inf"`, and so are these three when the event carries a schema that gives the source field another Kafka Connect type, such as `string` or `bytes` |
| `boolean` | `true` or `false` |
| `numeric(p, s)` | A number, a base64 string of the unscaled value, or an object with `scale` and `value` |
| `date` | An integer count of days since 1970-01-01 |
| `time` | An integer count of microseconds since midnight, or a string such as `02:12:51.219026Z` |
| `timestamp`, `timestamptz` | An ISO 8601 string or an integer |
| `bytea` | A base64 string |
| `T[]` | An array whose elements are each a value of `T` or `null` |

A JSON `null`, or a column the event does not carry, is stored as `NULL`. A column declared `nullable: false` accepts neither.

A create, update or snapshot read must carry a value for every primary key column in `after`; one that does not is refused.

A delete (`op: d`) is applied by its primary key, so each key column of `before` must carry a value its column is read from. A delete whose `before` leaves a key column out, or carries `null` for it, is refused. The rest of `before` is read too, as the row of any other event is: a value its column cannot hold, or a missing column declared `nullable: false`, refuses the delete, and the row stays. A delete never goes by its key alone: an image the dataset cannot read may be the image of another table, as when a source has changed its columns or its primary key since the dataset was declared, and the key columns of such an image can name a row the source did not delete. Debezium fills the other columns of `before` with placeholders under PostgreSQL's default replica identity, and with the deleted row's values under `REPLICA IDENTITY FULL`, so a dataset that declares each column with the type the source sends reads every delete. An update (`op: u`) is applied from `after`, and the values of its `before` are not checked against the columns.

A change event with a value its column cannot hold is refused with `400`, and nothing from the request is stored, including the other events of a batch. The message names the dataset, the column, the declared type and the kind of value received, never the value:

```text
Failed to decode CDC body for dataset 'orders': column 'amount' is declared `Float64`, but a change event carries a string for it. Send a JSON number, or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest
```

### Avro

| Mode | How |
|------|-----|
| Confluent wire format | Body starts with magic `0` + 4-byte schema id; set `schema_registry_url` on the dataset |
| Raw Avro | Body is a single Avro datum, and one with bytes after it is refused; set `avro_schema` param or `X-Avro-Schema` header |

An Avro value is stored by the rules of the table above, as the JSON value of the same type. An Avro `float` or `double` that is NaN or infinite is stored as that value in a `float32` or `float64` column, and is refused for a column of any other type. Avro has a float for those values, so a `float32` or `float64` column refuses the Avro strings `NaN`, `Infinity` and `-Infinity`, and Avro bytes, as it refuses every other string.

### Response

```json
{ "applied": 1, "dataset": "orders" }
```

The request **blocks until the batch is applied** (ack). Debezium Server / Embedded sinks should commit source offsets only after HTTP 200.

| Status | Meaning |
|--------|---------|
| 200 | Applied |
| 400 | Bad body or a decode failure, such as a value its column cannot hold: nothing from the request is stored. Also an apply failure |
| 404 | Dataset not registered for CDC ingest (not ready or wrong `from:`) |
| 403 | Write access required (auth) |
| 503 | Change stream stopped (dataset unloaded or reloading) — retry once ready |
| 504 | Timed out waiting for capacity (backpressure) or for the change to apply |

## Debezium Server sink

Use Debezium Server (or Embedded) with an HTTP sink pointed at Spice. Example `application.properties`:

```properties
debezium.sink.type=http
debezium.sink.http.url=http://spiced:8090/v1/datasets/orders/cdc
debezium.format.value=json
debezium.format.value.schemas.enable=false

# Source — any Debezium connector
debezium.source.connector.class=io.debezium.connector.oracle.OracleConnector
debezium.source.database.hostname=oracle
# ... connector-specific settings ...
# Schema change events carry no row change, and Spice refuses them.
debezium.source.include.schema.changes=false
```

The sink sends text, so it cannot push Avro. Push Avro from a program of your own, for example one that uses the Embedded Engine.

A ready-to-copy config lives under [`examples/cdc-debezium-ingest/`](../../examples/cdc-debezium-ingest/).

## Native vs push

| | Native (`postgres` / `mysql` / `mongodb`) | Push (`cdc`) |
|--|------------------------------------------|--------------|
| Capture | Inside `spiced` | Debezium plugin process |
| Kafka | No | No |
| Formats | Internal | JSON + Avro |
| Sources | Those Spice implements natively | Any Debezium source plugin |

Prefer native when available. Use push for Oracle, SQL Server, Db2, and other engines where Debezium already has a connector.

## Feature flag

Requires the `debezium` feature on `spiced` (enabled in default builds).
