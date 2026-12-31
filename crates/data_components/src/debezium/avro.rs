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

//! Decode Confluent-wire-format and raw Avro Debezium payloads into
//! [`ChangeEvent`](super::change_event::ChangeEvent)s.
//!
//! Confluent wire format: magic byte `0`, 4-byte big-endian schema id, Avro body.
//! Schema is resolved from a Schema Registry (`GET {url}/schemas/ids/{id}`) or
//! supplied explicitly (header / dataset param) for raw Avro bodies.
//!
//! # Formats
//!
//! - **JSON** path is in [`super::decode`]
//! - **Avro** path is this module

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use apache_avro::error::Details;
use apache_avro::util::{DEFAULT_MAX_ALLOCATION_BYTES, max_allocation_bytes};
use apache_avro::{
    Schema as AvroSchema, decode_with_max_allocation, schema::Name, types::Value as AvroValue,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parking_lot::Mutex;
use snafu::prelude::*;

use super::{
    arrow::{
        UnexpectedValue, column_mismatch, convert_time_unit, json_kind, non_finite_float,
        non_finite_float_name,
    },
    change_event::{ChangeEvent, Op, Payload, Source},
    decode::{self, Error as DecodeError, Result as DecodeResult},
};
use crate::cdc::ChangeBatch;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Avro body is empty"))]
    EmptyBody,

    #[snafu(display(
        "Avro CDC ingest requires a schema. Provide Confluent wire-format bytes with schema_registry_url, or pass an Avro schema via the X-Avro-Schema header / avro_schema param"
    ))]
    MissingSchema,

    #[snafu(display("Invalid Avro schema JSON: {source}"))]
    InvalidSchema { source: Box<apache_avro::Error> },

    #[snafu(display(
        "Invalid Avro schema: record '{name}' contains itself, directly or through other types. CDC ingest does not accept recursive Avro schemas; send a schema without self-referencing records"
    ))]
    RecursiveSchema { name: String },

    #[snafu(display("Failed to decode Avro datum: {source}"))]
    DecodeDatum { source: Box<apache_avro::Error> },

    /// A value that the column it is sent for is not read from. The decoder's
    /// error is the whole message, as for the same value sent as JSON.
    #[snafu(display("{source}"))]
    ColumnValue { source: super::arrow::Error },

    #[snafu(display(
        "Failed to decode Avro datum: a {datum_bytes}-byte datum can decode to at most {limit} bytes, and this one declares more. Check that its array, map, bytes, string and fixed lengths match the data it carries. For details, visit: https://spiceai.org/docs/features/cdc"
    ))]
    DecodeLimit { datum_bytes: usize, limit: usize },

    #[snafu(display("Failed to fetch schema id {schema_id} from registry {url}: {message}"))]
    RegistryFetch {
        url: String,
        schema_id: u32,
        message: String,
    },

    #[snafu(display("Failed to map Avro Debezium payload: {message}"))]
    MapPayload { message: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

type SchemaCacheKey = (String, u32);
type SchemaCache = HashMap<SchemaCacheKey, Arc<AvroSchema>>;

/// Process-wide cache of Schema Registry schemas by (`base_url`, id).
static SCHEMA_CACHE: std::sync::LazyLock<Mutex<SchemaCache>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Registry schema ids are stable and few per deployment; the cap only bounds
/// memory if a process fetches from many registries or churns schema ids.
const SCHEMA_CACHE_MAX: usize = 256;

/// Process-wide cache of explicitly-supplied schemas (dataset `avro_schema`
/// param or `X-Avro-Schema` header), keyed by the schema JSON text so the same
/// schema is parsed once, not on every request.
static EXPLICIT_SCHEMA_CACHE: std::sync::LazyLock<Mutex<HashMap<String, Arc<AvroSchema>>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Real deployments use a handful of schemas; the cap only bounds memory if a
/// client streams many distinct `X-Avro-Schema` values.
const EXPLICIT_SCHEMA_CACHE_MAX: usize = 32;

/// Shared HTTP client for Schema Registry fetches (connection reuse). The
/// client-level timeouts below are best-effort; the hard bound is the
/// `tokio::time::timeout` wrapping the whole fetch in `fetch_schema`, so a
/// registry that hangs mid-connect or mid-body-read cannot stall ingest even if
/// the builder fell back to a client without configured timeouts.
static REGISTRY_CLIENT: std::sync::LazyLock<reqwest::Client> = std::sync::LazyLock::new(|| {
    // Schemas are read through `http_body_limit`, which decodes them while refusing
    // decompression amplification.
    http_body_limit::decode_manually(reqwest::Client::builder())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default()
});

/// Hard wall-clock bound on a full Schema Registry fetch (connect + body read),
/// enforced independently of the HTTP client's own timeouts.
const REGISTRY_FETCH_TIMEOUT: Duration = Duration::from_secs(15);

/// Bytes of decoded values a CDC Avro body may build per byte of the body, once past
/// [`http_body_limit::RATIO_CHECK_FLOOR_BYTES`]. A one-byte nullable field decodes to
/// under 150 bytes plus its name; items such as `null` decode from no input at all.
const MAX_DECODED_BYTES_PER_BODY_BYTE: usize = 256;

/// The decode budget for an Avro datum of `encoded_len` bytes:
/// [`MAX_DECODED_BYTES_PER_BODY_BYTE`] times its length, at least
/// [`http_body_limit::RATIO_CHECK_FLOOR_BYTES`] and at most apache-avro's per-datum limit.
fn decode_budget(encoded_len: usize) -> usize {
    encoded_len
        .saturating_mul(MAX_DECODED_BYTES_PER_BODY_BYTE)
        .max(http_body_limit::RATIO_CHECK_FLOOR_BYTES)
        .min(max_allocation_bytes(DEFAULT_MAX_ALLOCATION_BYTES))
}

/// Options for decoding an Avro CDC body.
#[derive(Debug, Clone, Default)]
pub struct AvroDecodeOptions {
    /// Confluent / Apicurio-compatible registry base URL (no trailing path).
    pub schema_registry_url: Option<String>,
    /// Explicit Avro schema JSON (raw Avro body, or override).
    pub avro_schema_json: Option<String>,
}

/// Decode one Avro-encoded Debezium record into change events.
///
/// Async because resolving a Confluent wire-format schema id may fetch from
/// the Schema Registry; cached schemas resolve without I/O.
///
/// No table is named here, so a float that is not finite is converted to the
/// string that names it whatever column it is for.
/// [`avro_body_to_change_batch`] checks each one against the column it is
/// for.
pub async fn parse_avro_change_events(
    body: &[u8],
    options: &AvroDecodeOptions,
) -> Result<Vec<ChangeEvent>> {
    parse_avro_change_events_for(body, options, None).await
}

/// The table a change event is decoded for: its columns, and the primary key
/// its changes are applied by, empty when it has none.
#[derive(Clone, Copy)]
struct Table<'a> {
    columns: &'a Schema,
    primary_key: &'a [String],
}

/// [`parse_avro_change_events`] for `table`, when given.
async fn parse_avro_change_events_for(
    body: &[u8],
    options: &AvroDecodeOptions,
    table: Option<Table<'_>>,
) -> Result<Vec<ChangeEvent>> {
    ensure!(!body.is_empty(), EmptyBodySnafu);

    // Prefer an explicit schema (raw Avro body). Confluent wire format is only
    // selected when a registry URL is configured — many raw Avro datums start
    // with `0` (e.g. union null branch) and would otherwise be misdetected.
    let (schema, datum) = if let Some(schema_json) = options.avro_schema_json.as_deref() {
        (parse_explicit_schema(schema_json)?, body)
    } else if options.schema_registry_url.is_some() && is_confluent_wire_format(body) {
        let (schema_id, datum) = split_confluent_wire(body)?;
        let registry = options
            .schema_registry_url
            .as_deref()
            .context(MissingSchemaSnafu)?;
        let schema = fetch_schema(registry, schema_id).await?;
        (schema, datum)
    } else {
        return MissingSchemaSnafu.fail();
    };

    let limit = decode_budget(datum.len());
    let value =
        decode_with_max_allocation(schema.as_ref(), &mut std::io::Cursor::new(datum), limit)
            .map_err(|e| match e.details() {
                Details::MemoryAllocation { .. } => Error::DecodeLimit {
                    datum_bytes: datum.len(),
                    limit,
                },
                _ => Error::DecodeDatum {
                    source: Box::new(e),
                },
            })?;
    let event = avro_value_to_change_event(&value, table)?;
    Ok(vec![event])
}

/// Decode Avro body and convert to a [`ChangeBatch`].
pub async fn avro_body_to_change_batch(
    table_schema: &SchemaRef,
    primary_keys: &[String],
    body: &[u8],
    options: &AvroDecodeOptions,
) -> DecodeResult<ChangeBatch> {
    let table = Table {
        columns: table_schema.as_ref(),
        primary_key: primary_keys,
    };
    let events = parse_avro_change_events_for(body, options, Some(table))
        .await
        .map_err(|e| match e {
            Error::ColumnValue { source } => DecodeError::Convert { source },
            other => DecodeError::Invalid {
                message: other.to_string(),
            },
        })?;
    decode::change_events_to_batch(table_schema, primary_keys, &events)
}

/// Parse (or fetch from cache) an explicitly-supplied Avro schema JSON.
fn parse_explicit_schema(schema_json: &str) -> Result<Arc<AvroSchema>> {
    if let Some(schema) = EXPLICIT_SCHEMA_CACHE.lock().get(schema_json).cloned() {
        return Ok(schema);
    }
    let schema = Arc::new(parse_schema(schema_json)?);
    let mut cache = EXPLICIT_SCHEMA_CACHE.lock();
    if cache.len() >= EXPLICIT_SCHEMA_CACHE_MAX {
        cache.clear();
    }
    cache.insert(schema_json.to_string(), Arc::clone(&schema));
    Ok(schema)
}

/// Parse an Avro schema for CDC ingest, rejecting recursive schemas. The Avro
/// decoder recurses once per nested record with no depth limit, so with a
/// recursive schema the request body would set the recursion depth.
fn parse_schema(schema_json: &str) -> Result<AvroSchema> {
    let schema = AvroSchema::parse_str(schema_json).map_err(|e| Error::InvalidSchema {
        source: Box::new(e),
    })?;
    if let Some(name) = recursive_record_name(&schema) {
        return RecursiveSchemaSnafu {
            name: name.fullname(None),
        }
        .fail();
    }
    Ok(schema)
}

/// Returns the name of a record that refers to itself, directly or through
/// other types. The parser resolves a reference to a record still being
/// defined, by name or alias, to a `Schema::Ref` with that record's full name,
/// so every cycle closes at a `Ref` that names an enclosing record.
fn recursive_record_name(schema: &AvroSchema) -> Option<&Name> {
    fn visit<'a>(schema: &'a AvroSchema, enclosing: &mut Vec<&'a Name>) -> Option<&'a Name> {
        match schema {
            AvroSchema::Ref { name } => enclosing.contains(&name).then_some(name),
            AvroSchema::Record(record) => {
                enclosing.push(&record.name);
                let found = record
                    .fields
                    .iter()
                    .find_map(|field| visit(&field.schema, enclosing));
                enclosing.pop();
                found
            }
            AvroSchema::Array(array) => visit(&array.items, enclosing),
            AvroSchema::Map(map) => visit(&map.types, enclosing),
            AvroSchema::Union(union) => union
                .variants()
                .iter()
                .find_map(|variant| visit(variant, enclosing)),
            _ => None,
        }
    }
    visit(schema, &mut Vec::new())
}

fn is_confluent_wire_format(body: &[u8]) -> bool {
    body.len() > 5 && body[0] == 0
}

fn split_confluent_wire(body: &[u8]) -> Result<(u32, &[u8])> {
    ensure!(body.len() > 5 && body[0] == 0, EmptyBodySnafu);
    let id = u32::from_be_bytes([body[1], body[2], body[3], body[4]]);
    Ok((id, &body[5..]))
}

async fn fetch_schema(registry_url: &str, schema_id: u32) -> Result<Arc<AvroSchema>> {
    let base = registry_url.trim_end_matches('/');
    let key = (base.to_string(), schema_id);
    if let Some(schema) = SCHEMA_CACHE.lock().get(&key).cloned() {
        return Ok(schema);
    }

    let url = format!("{base}/schemas/ids/{schema_id}");
    // Hard-bound the entire network operation (connect + send + body read) so a
    // registry that hangs at any stage cannot stall ingest, independent of
    // whether the client's own timeouts were configured.
    let fetch = async {
        let response = REGISTRY_CLIENT
            .get(&url)
            .header(
                "Accept",
                "application/vnd.schemaregistry.v1+json, application/json",
            )
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Ok(Err(format!("HTTP {status}")));
        }
        let response =
            match http_body_limit::buffer(response, http_body_limit::Limit::METADATA).await {
                Ok(response) => response,
                Err(http_body_limit::Error::Read { source }) => return Err(source),
                Err(refused) => return Ok(Err(refused.to_string())),
            };
        Ok::<_, reqwest::Error>(Ok(response.json::<serde_json::Value>().await?))
    };

    let body: serde_json::Value = match tokio::time::timeout(REGISTRY_FETCH_TIMEOUT, fetch).await {
        Ok(Ok(Ok(body))) => body,
        Ok(Ok(Err(message))) => {
            return RegistryFetchSnafu {
                url: base.to_string(),
                schema_id,
                message,
            }
            .fail();
        }
        Ok(Err(e)) => {
            return RegistryFetchSnafu {
                url: base.to_string(),
                schema_id,
                message: e.to_string(),
            }
            .fail();
        }
        Err(_) => {
            return RegistryFetchSnafu {
                url: base.to_string(),
                schema_id,
                message: format!("timed out after {}s", REGISTRY_FETCH_TIMEOUT.as_secs()),
            }
            .fail();
        }
    };
    let schema_str = body
        .get("schema")
        .and_then(|v| v.as_str())
        .context(RegistryFetchSnafu {
            url: base.to_string(),
            schema_id,
            message: "response missing 'schema' field".to_string(),
        })?;

    let schema = Arc::new(parse_schema(schema_str)?);
    let mut cache = SCHEMA_CACHE.lock();
    if cache.len() >= SCHEMA_CACHE_MAX {
        cache.clear();
    }
    cache.insert(key, Arc::clone(&schema));
    Ok(schema)
}

/// The schema kind of an Avro value, for errors. A value's `Debug` output
/// would include the row data (a record prints every field), which can hold
/// credentials, so errors name only the kind.
fn avro_kind(value: &AvroValue) -> apache_avro::schema::SchemaKind {
    apache_avro::schema::SchemaKind::from(value)
}

fn avro_value_to_change_event(value: &AvroValue, table: Option<Table<'_>>) -> Result<ChangeEvent> {
    let record = match value {
        AvroValue::Record(fields) => fields,
        AvroValue::Union(_, inner) => {
            return avro_value_to_change_event(inner, table);
        }
        other => {
            return MapPayloadSnafu {
                message: format!("expected Avro record at root, got {:?}", avro_kind(other)),
            }
            .fail();
        }
    };

    // Full envelope `{ payload: {...} }` or payload-as-root.
    let fields: &[(String, AvroValue)] = if let Some((_, AvroValue::Record(payload))) =
        record.iter().find(|(k, _)| k == "payload")
    {
        payload.as_slice()
    } else {
        record.as_slice()
    };

    let field = |name: &str| -> Option<&AvroValue> {
        fields.iter().find(|(k, _)| k == name).map(|(_, v)| v)
    };

    let op = match field("op") {
        Some(AvroValue::String(s)) => parse_op(s)?,
        Some(AvroValue::Union(_, inner)) => match inner.as_ref() {
            AvroValue::String(s) => parse_op(s)?,
            other => {
                return MapPayloadSnafu {
                    message: format!("op must be a string, got {:?}", avro_kind(other)),
                }
                .fail();
            }
        },
        other => {
            return MapPayloadSnafu {
                message: format!("missing or invalid op field: {:?}", other.map(avro_kind)),
            }
            .fail();
        }
    };

    // What the decoder reads of each image. A delete is applied from the
    // whole of `before`, as it is from JSON. Every other operation is applied
    // from `after`, and an update of a table without a primary key from both.
    let primary_key = table.map_or(&[][..], |table| table.primary_key);
    let before_is_read = |_: &str| match op {
        Op::Delete => true,
        Op::Update => primary_key.is_empty(),
        _ => false,
    };
    let after_is_read = |_: &str| !matches!(op, Op::Delete);
    let before = field("before")
        .map(|row| avro_row_to_json(row, table, &before_is_read))
        .transpose()?
        .filter(|v| !v.is_null());

    let after = field("after")
        .map(|row| avro_row_to_json(row, table, &after_is_read))
        .transpose()?
        .unwrap_or(serde_json::Value::Null);

    let ts_ms = field("ts_ms").map(avro_to_i64).transpose()?.unwrap_or(0);

    let source = field("source")
        .map(avro_to_source)
        .transpose()?
        .unwrap_or_default();

    Ok(ChangeEvent {
        schema: None,
        payload: Payload {
            before,
            after,
            source,
            op,
            ts_ms,
            transaction: None,
        },
    })
}

fn parse_op(s: &str) -> Result<Op> {
    match s {
        "c" => Ok(Op::Create),
        "u" => Ok(Op::Update),
        "d" => Ok(Op::Delete),
        "r" => Ok(Op::Read),
        "t" => Ok(Op::Truncate),
        "m" => Ok(Op::Message),
        other => MapPayloadSnafu {
            message: format!("unknown Debezium op '{other}'"),
        }
        .fail(),
    }
}

fn avro_to_source(value: &AvroValue) -> Result<Source> {
    let json = avro_to_json(value)?;
    serde_json::from_value(json).map_err(|e| Error::MapPayload {
        message: format!("invalid source block: {e}"),
    })
}

fn avro_to_i64(value: &AvroValue) -> Result<i64> {
    match value {
        AvroValue::Long(v) => Ok(*v),
        AvroValue::Int(v) => Ok(i64::from(*v)),
        AvroValue::Union(_, inner) => avro_to_i64(inner),
        other => MapPayloadSnafu {
            message: format!("expected int/long, got {:?}", avro_kind(other)),
        }
        .fail(),
    }
}

/// What a change event carries where a float that is not finite is sent for a
/// column of another type, as [`UnexpectedValue::JsonType`] names it.
const NON_FINITE_NUMBER: &str = "a number that is not finite";

/// Converts a `before` or `after` row for `table`.
///
/// An Avro value has a type, and its JSON does not keep it: [`avro_to_json`]
/// names a float that is not finite by a string, as it writes text and bytes.
/// The decoder reads that string as the float in a floating-point column, and
/// as text anywhere else. So two values are refused here, by the column's name
/// and type, in every column that `is_read`:
///
/// - a float that is not finite, in a place a float is not read from. A text
///   column would store its name where it refuses a finite float, and a
///   decimal column would read the name as base64.
/// - text or bytes whose JSON string names such a float, in a place a float is
///   read from. The source sent no float.
///
/// In a column that is not read (see `avro_value_to_change_event`) either
/// becomes a JSON `null`, which stores nothing and refuses nothing that the
/// decoder reads.
fn avro_row_to_json(
    row: &AvroValue,
    table: Option<Table<'_>>,
    is_read: &impl Fn(&str) -> bool,
) -> Result<serde_json::Value> {
    let Some(table) = table else {
        return avro_to_json(row);
    };
    match row {
        AvroValue::Union(_, inner) => avro_row_to_json(inner, Some(table), is_read),
        AvroValue::Record(fields) => row_columns_to_json(
            fields.iter().map(|(name, value)| (name, value)),
            table.columns,
            is_read,
        ),
        AvroValue::Map(entries) => row_columns_to_json(entries.iter(), table.columns, is_read),
        other => avro_to_json(other),
    }
}

fn row_columns_to_json<'a>(
    entries: impl Iterator<Item = (&'a String, &'a AvroValue)>,
    columns: &Schema,
    is_read: &impl Fn(&str) -> bool,
) -> Result<serde_json::Value> {
    let mut row = serde_json::Map::new();
    for (name, value) in entries {
        let mut json = avro_to_json(value)?;
        // The decoder reads the value into every column of this name.
        let misread = columns
            .fields()
            .iter()
            .filter(|column| column.name() == name)
            .find_map(|column| misread_float(value, &json, column).map(|found| (column, found)));
        if let Some((column, (found, in_array))) = misread {
            if is_read(name) {
                return Err(Error::ColumnValue {
                    source: column_mismatch(column, UnexpectedValue::JsonType(found), in_array),
                });
            }
            json = serde_json::Value::Null;
        }
        if let Some(column) = columns.fields().iter().find(|column| column.name() == name)
            && let Err((found, in_array)) = to_column_unit(value, &mut json, column.data_type())
        {
            if is_read(name) {
                return Err(Error::ColumnValue {
                    source: column_mismatch(column, found, in_array),
                });
            }
            json = serde_json::Value::Null;
        }
        row.insert(name.clone(), json);
    }
    Ok(serde_json::Value::Object(row))
}

/// Rewrites `json`, the JSON of a time or timestamp `value`, or of an array of
/// them, in the unit a time or timestamp column of `data_type` counts in. The
/// Avro type names the unit of the value, its JSON does not, and the decoder
/// reads an integer without one in the column's own unit. So a date, time or
/// timestamp for a date, time or timestamp column of another kind is refused
/// here too. The error says
/// whether the value is an element of the column's array.
fn to_column_unit(
    value: &AvroValue,
    json: &mut serde_json::Value,
    data_type: &DataType,
) -> Result<(), (UnexpectedValue, bool)> {
    let value = through_unions(value);
    if let (AvroValue::Array(items), serde_json::Value::Array(jsons), DataType::List(item)) =
        (value, &mut *json, data_type)
    {
        return items.iter().zip(jsons).try_for_each(|(value, json)| {
            to_column_unit(value, json, item.data_type()).map_err(|(found, _)| (found, true))
        });
    }
    let (is_time, is_timestamp, to) = match data_type {
        DataType::Date32 | DataType::Date64 => (false, false, None),
        DataType::Time32(unit) | DataType::Time64(unit) => (true, false, Some(*unit)),
        DataType::Timestamp(unit, _) => (false, true, Some(*unit)),
        _ => return Ok(()),
    };
    let refuse = |found| Err((UnexpectedValue::JsonType(found), false));
    let (count, from) = match value {
        AvroValue::Date(_) if to.is_some() => return refuse("a date"),
        AvroValue::TimeMillis(_) | AvroValue::TimeMicros(_) if !is_time => {
            return refuse("a time of day");
        }
        AvroValue::TimestampMillis(_)
        | AvroValue::TimestampMicros(_)
        | AvroValue::LocalTimestampMillis(_)
        | AvroValue::LocalTimestampMicros(_)
            if !is_timestamp =>
        {
            return refuse("a timestamp");
        }
        AvroValue::TimeMillis(count) => (i64::from(*count), TimeUnit::Millisecond),
        AvroValue::TimestampMillis(count) | AvroValue::LocalTimestampMillis(count) => {
            (*count, TimeUnit::Millisecond)
        }
        AvroValue::TimeMicros(count)
        | AvroValue::TimestampMicros(count)
        | AvroValue::LocalTimestampMicros(count) => (*count, TimeUnit::Microsecond),
        _ => return Ok(()),
    };
    let Some(to) = to else {
        return Ok(());
    };
    let count =
        convert_time_unit(count, from, to).ok_or((UnexpectedValue::IntegerOutOfRange, false))?;
    *json = serde_json::json!(count);
    Ok(())
}

fn through_unions(value: &AvroValue) -> &AvroValue {
    match value {
        AvroValue::Union(_, inner) => through_unions(inner),
        other => other,
    }
}

/// Whether `value` is, or holds at any depth, a float that is not finite.
fn holds_non_finite_float(value: &AvroValue) -> bool {
    match value {
        AvroValue::Float(f) => !f.is_finite(),
        AvroValue::Double(f) => !f.is_finite(),
        AvroValue::Union(_, inner) => holds_non_finite_float(inner),
        AvroValue::Array(items) => items.iter().any(holds_non_finite_float),
        AvroValue::Map(entries) => entries.values().any(holds_non_finite_float),
        AvroValue::Record(fields) => fields
            .iter()
            .any(|(_, value)| holds_non_finite_float(value)),
        _ => false,
    }
}

/// What the decoder would misread in `json`, the JSON of the `value` sent for
/// `column`: what the value is, as [`UnexpectedValue::JsonType`] names it, and
/// whether it is an element of the column's array.
///
/// The decoder reads a float from the value of a `Float32` or `Float64`
/// column and from each element of an array of them, and from nowhere else:
/// not from another column type, and not from inside a record, a map or a
/// nested array. A float that is not finite is misread in any other place, and
/// in such a place a string that names one is misread unless a float wrote it.
fn misread_float(
    value: &AvroValue,
    json: &serde_json::Value,
    column: &Field,
) -> Option<(&'static str, bool)> {
    let is_float =
        |data_type: &DataType| matches!(data_type, DataType::Float32 | DataType::Float64);
    let misread = |value: &AvroValue, json: &serde_json::Value, read_as_float: bool| {
        let value = through_unions(value);
        if read_as_float && matches!(value, AvroValue::Float(_) | AvroValue::Double(_)) {
            None
        } else if holds_non_finite_float(value) {
            Some(NON_FINITE_NUMBER)
        } else if read_as_float
            && json
                .as_str()
                .is_some_and(|text| non_finite_float(text).is_some())
        {
            Some(json_kind(json))
        } else {
            None
        }
    };
    match (through_unions(value), json, column.data_type()) {
        (AvroValue::Array(items), serde_json::Value::Array(jsons), DataType::List(item)) => {
            let reads_floats = is_float(item.data_type());
            items
                .iter()
                .zip(jsons)
                .find_map(|(item, json)| misread(item, json, reads_floats))
                .map(|found| (found, true))
        }
        (value, json, data_type) => {
            misread(value, json, is_float(data_type)).map(|found| (found, false))
        }
    }
}

fn avro_to_json(value: &AvroValue) -> Result<serde_json::Value> {
    Ok(match value {
        AvroValue::Null => serde_json::Value::Null,
        AvroValue::Boolean(b) => serde_json::Value::Bool(*b),
        AvroValue::Int(i) => serde_json::json!(i),
        AvroValue::Long(i) => serde_json::json!(i),
        // JSON has no number for a float that is not finite, so it travels as
        // the string that names it, which a float column reads back.
        // `avro_row_to_json` refuses one in any other place, and a string
        // that names one where no float wrote it.
        AvroValue::Float(f) => match non_finite_float_name(f64::from(*f)) {
            Some(name) => serde_json::Value::String(name.to_string()),
            None => serde_json::json!(f),
        },
        AvroValue::Double(f) => match non_finite_float_name(*f) {
            Some(name) => serde_json::Value::String(name.to_string()),
            None => serde_json::json!(f),
        },
        AvroValue::String(s) | AvroValue::Enum(_, s) => serde_json::Value::String(s.clone()),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => serde_json::Value::String(
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b),
        ),
        AvroValue::Array(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for item in items {
                arr.push(avro_to_json(item)?);
            }
            serde_json::Value::Array(arr)
        }
        AvroValue::Map(map) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in map {
                obj.insert(k.clone(), avro_to_json(v)?);
            }
            serde_json::Value::Object(obj)
        }
        AvroValue::Record(fields) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in fields {
                obj.insert(k.clone(), avro_to_json(v)?);
            }
            serde_json::Value::Object(obj)
        }
        AvroValue::Union(_, inner) => avro_to_json(inner)?,
        AvroValue::Decimal(d) => {
            // Represent as string to preserve precision through JSON→Arrow path.
            serde_json::Value::String(format!("{d:?}"))
        }
        AvroValue::Uuid(u) => serde_json::Value::String(u.to_string()),
        AvroValue::Date(d) => serde_json::json!(d),
        AvroValue::TimeMillis(t) => serde_json::json!(t),
        AvroValue::TimestampMillis(t) | AvroValue::LocalTimestampMillis(t) => {
            serde_json::json!(t)
        }
        AvroValue::TimeMicros(t)
        | AvroValue::TimestampMicros(t)
        | AvroValue::LocalTimestampMicros(t) => serde_json::json!(t),
        AvroValue::Duration(d) => serde_json::Value::String(format!("{d:?}")),
        other => {
            return MapPayloadSnafu {
                message: format!(
                    "unsupported Avro value type for JSON conversion: {:?}",
                    avro_kind(other)
                ),
            }
            .fail();
        }
    })
}

#[cfg(test)]
mod tests {

    /// Avro mapping errors name the value's kind, never its contents: a
    /// record's `Debug` output prints every field of the row.
    #[test]
    fn mapping_errors_never_show_row_values() {
        const FAKE_SECRET: &str = "FAKE-api-key-do-not-log-0000";
        let not_a_record = AvroValue::Array(vec![AvroValue::Record(vec![(
            "api_key".to_string(),
            AvroValue::String(FAKE_SECRET.to_string()),
        )])]);
        let bad_op = AvroValue::Record(vec![(
            "op".to_string(),
            AvroValue::Union(
                0,
                Box::new(AvroValue::Record(vec![(
                    "api_key".to_string(),
                    AvroValue::String(FAKE_SECRET.to_string()),
                )])),
            ),
        )]);
        for value in [not_a_record, bad_op] {
            let Err(err) = super::avro_value_to_change_event(&value, None) else {
                panic!("must not map");
            };
            for rendered in [err.to_string(), format!("{err:?}")] {
                assert!(
                    !rendered.contains(FAKE_SECRET),
                    "row value leaked: {rendered}"
                );
                assert!(!rendered.contains("api_key"), "row leaked: {rendered}");
            }
        }
    }
    use super::*;
    use apache_avro::{to_avro_datum, types::Record};

    #[tokio::test]
    async fn decodes_raw_avro_payload() {
        let schema = r#"{
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "before", "type": ["null", {
                    "type": "record", "name": "Value",
                    "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "name", "type": "string"}
                    ]
                }], "default": null},
                {"name": "after", "type": ["null", "Value"], "default": null},
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": "long", "default": 0}
            ]
        }"#;
        let avro_schema = AvroSchema::parse_str(schema).expect("schema");
        let mut record = Record::new(&avro_schema).expect("record");
        record.put(
            "after",
            AvroValue::Union(
                1,
                Box::new(AvroValue::Record(vec![
                    ("id".to_string(), AvroValue::Long(7)),
                    ("name".to_string(), AvroValue::String("n".into())),
                ])),
            ),
        );
        record.put("before", AvroValue::Union(0, Box::new(AvroValue::Null)));
        record.put("op", AvroValue::String("c".into()));
        record.put("ts_ms", AvroValue::Long(42));

        let datum = to_avro_datum(&avro_schema, record).expect("datum");
        let events = parse_avro_change_events(
            &datum,
            &AvroDecodeOptions {
                avro_schema_json: Some(schema.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("parse");
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0].payload.op, Op::Create));
        assert_eq!(events[0].payload.after["id"], 7);
        assert_eq!(events[0].payload.ts_ms, 42);
    }

    /// Regression test for #17751: an Avro `double` or `float` that is not
    /// finite is stored as the float it is, like a finite one, never as NULL.
    #[tokio::test]
    async fn a_float_that_is_not_finite_keeps_its_value() {
        use arrow::array::{Array, AsArray};
        use arrow::datatypes::{DataType, Field, Float32Type, Float64Type, Schema};

        let schema = r#"{
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "before", "type": ["null", {
                    "type": "record", "name": "Value",
                    "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "d", "type": "double"},
                        {"name": "f", "type": "float"}
                    ]
                }], "default": null},
                {"name": "after", "type": ["null", "Value"], "default": null},
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": "long", "default": 0}
            ]
        }"#;
        let avro_schema = AvroSchema::parse_str(schema).expect("schema");
        let table_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("d", DataType::Float64, true),
            Field::new("f", DataType::Float32, true),
        ]));
        let options = AvroDecodeOptions {
            avro_schema_json: Some(schema.to_string()),
            ..Default::default()
        };
        let cases = [
            (f64::NAN, f32::NAN),
            (f64::INFINITY, f32::INFINITY),
            (f64::NEG_INFINITY, f32::NEG_INFINITY),
            (75.25, 1.5),
        ];
        for (double, float) in cases {
            let mut record = Record::new(&avro_schema).expect("record");
            record.put(
                "after",
                AvroValue::Union(
                    1,
                    Box::new(AvroValue::Record(vec![
                        ("id".to_string(), AvroValue::Long(7)),
                        ("d".to_string(), AvroValue::Double(double)),
                        ("f".to_string(), AvroValue::Float(float)),
                    ])),
                ),
            );
            record.put("before", AvroValue::Union(0, Box::new(AvroValue::Null)));
            record.put("op", AvroValue::String("c".into()));
            record.put("ts_ms", AvroValue::Long(42));
            let datum = to_avro_datum(&avro_schema, record).expect("datum");

            let batch =
                avro_body_to_change_batch(&table_schema, &["id".to_string()], &datum, &options)
                    .await
                    .unwrap_or_else(|err| panic!("{double} and {float}: {err}"));
            let data = batch.data(0);
            let stored_double = data.column(1).as_primitive::<Float64Type>();
            let stored_float = data.column(2).as_primitive::<Float32Type>();
            assert!(stored_double.is_valid(0), "{double} was stored as NULL");
            assert!(stored_float.is_valid(0), "{float} was stored as NULL");
            if double.is_nan() {
                assert!(stored_double.value(0).is_nan() && stored_float.value(0).is_nan());
            } else {
                assert_eq!(stored_double.value(0).to_bits(), double.to_bits());
                assert_eq!(stored_float.value(0).to_bits(), float.to_bits());
            }
        }
    }

    /// An Avro schema of a change event whose rows hold a `double` in `d`
    /// and an array of them in `a`, and the datum of one event with the given
    /// `before` and `after` rows, each `(d, a)` with the key `id` 7.
    fn datum_with_rows(
        op: &str,
        before: Option<(f64, &[f64])>,
        after: Option<(f64, &[f64])>,
    ) -> (String, Vec<u8>) {
        let schema = r#"{
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "before", "type": ["null", {
                    "type": "record", "name": "Value",
                    "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "d", "type": "double"},
                        {"name": "a", "type": {"type": "array", "items": "double"}}
                    ]
                }], "default": null},
                {"name": "after", "type": ["null", "Value"], "default": null},
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": "long", "default": 0}
            ]
        }"#;
        let avro_schema = AvroSchema::parse_str(schema).expect("schema");
        let row = |row: Option<(f64, &[f64])>| match row {
            Some((d, a)) => AvroValue::Union(
                1,
                Box::new(AvroValue::Record(vec![
                    ("id".to_string(), AvroValue::Long(7)),
                    ("d".to_string(), AvroValue::Double(d)),
                    (
                        "a".to_string(),
                        AvroValue::Array(a.iter().copied().map(AvroValue::Double).collect()),
                    ),
                ])),
            ),
            None => AvroValue::Union(0, Box::new(AvroValue::Null)),
        };
        let mut record = Record::new(&avro_schema).expect("record");
        record.put("before", row(before));
        record.put("after", row(after));
        record.put("op", AvroValue::String(op.into()));
        record.put("ts_ms", AvroValue::Long(42));
        let datum = to_avro_datum(&avro_schema, record).expect("datum");
        (schema.to_string(), datum)
    }

    /// The datum of a create (`after`) or a delete (`before`) of one row.
    fn datum_with_doubles(op: &str, d: f64, a: &[f64]) -> (String, Vec<u8>) {
        if op == "d" {
            datum_with_rows(op, Some((d, a)), None)
        } else {
            datum_with_rows(op, None, Some((d, a)))
        }
    }

    /// A float that is not finite is a float only for a floating-point
    /// column. Sent for a column of another type it is refused by that
    /// column's name and type, as a finite float is: read as the string that
    /// names it, a text column would store it, and a delete would be applied
    /// to the row whose text key is that string.
    #[tokio::test]
    async fn a_float_that_is_not_finite_is_refused_for_a_column_of_another_type() {
        use super::super::arrow::Error as ColumnError;
        use arrow::datatypes::{DataType, Field, Schema};

        let list = |item: DataType| DataType::List(Arc::new(Field::new("item", item, true)));
        let table = |d: DataType, a: DataType| -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("d", d, true),
                Field::new("a", a, true),
            ]))
        };
        let refused = |schema: SchemaRef,
                       key: &'static str,
                       op: &'static str,
                       d: f64,
                       a: Vec<f64>| async move {
            let (avro_schema, datum) = datum_with_doubles(op, d, &a);
            let options = AvroDecodeOptions {
                avro_schema_json: Some(avro_schema),
                ..Default::default()
            };
            let err = avro_body_to_change_batch(&schema, &[key.to_string()], &datum, &options)
                .await
                .expect_err("the event must be refused");
            let DecodeError::Convert {
                source:
                    ColumnError::ColumnTypeMismatch {
                        column,
                        data_type,
                        found,
                        in_array,
                    },
            } = err
            else {
                panic!("{op} of {d} and {a:?}: not a column error: {err:?}");
            };
            (column, data_type, found, in_array)
        };
        let not_finite = UnexpectedValue::JsonType("a number that is not finite");

        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            for data_type in [
                DataType::Utf8,
                DataType::Int64,
                DataType::Boolean,
                DataType::Date32,
                DataType::Decimal128(10, 2),
                DataType::Binary,
                list(DataType::Float64),
            ] {
                let schema = table(data_type.clone(), list(DataType::Float64));
                assert_eq!(
                    refused(schema, "id", "c", value, vec![1.5]).await,
                    ("d".to_string(), data_type.clone(), not_finite, false),
                    "{value} for a column declared {data_type}"
                );
            }
            for item in [DataType::Utf8, DataType::Int64, DataType::Boolean] {
                let schema = table(DataType::Float64, list(item.clone()));
                assert_eq!(
                    refused(schema, "id", "c", 1.5, vec![1.5, value]).await,
                    ("a".to_string(), list(item.clone()), not_finite, true),
                    "{value} in an array of {item}"
                );
            }
            // A delete whose text key the float would name is refused too.
            let keyed_by_text = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("d", DataType::Utf8, false),
                Field::new("a", list(DataType::Float64), true),
            ]));
            assert_eq!(
                refused(keyed_by_text, "d", "d", value, vec![]).await,
                ("d".to_string(), DataType::Utf8, not_finite, false),
                "a delete keyed by {value}"
            );
        }

        // A finite float is refused for the same columns, as the number it is.
        let schema = table(DataType::Utf8, list(DataType::Utf8));
        assert_eq!(
            refused(schema, "id", "c", 75.25, vec![]).await,
            (
                "d".to_string(),
                DataType::Utf8,
                UnexpectedValue::JsonType("a non-integer number"),
                false
            )
        );

        // And each one is stored by floating-point columns, alone and in an array.
        let schema = table(DataType::Float64, list(DataType::Float32));
        let (avro_schema, datum) =
            datum_with_doubles("c", f64::NEG_INFINITY, &[f64::INFINITY, 2.5, f64::NAN]);
        let options = AvroDecodeOptions {
            avro_schema_json: Some(avro_schema),
            ..Default::default()
        };
        let batch = avro_body_to_change_batch(&schema, &["id".to_string()], &datum, &options)
            .await
            .expect("floating-point columns store the values");
        let rendered = arrow::util::pretty::pretty_format_batches(&[batch.data_batch()])
            .expect("the row formats")
            .to_string();
        assert_eq!(
            rendered,
            "+----+------+-----------------+\n\
             | id | d    | a               |\n\
             +----+------+-----------------+\n\
             | 7  | -inf | [inf, 2.5, NaN] |\n\
             +----+------+-----------------+"
        );
    }

    /// A change is refused only by what it reads. A delete reads the whole of
    /// `before`, so a float that is not finite in a column of it that holds
    /// none refuses the delete, as the same image sent as JSON does. An
    /// update applied by primary key is applied from `after`, so the same
    /// `before` does not refuse it. Without a primary key an update reads
    /// `before` too, and is refused.
    #[tokio::test]
    async fn a_misplaced_float_in_before_refuses_only_a_change_that_reads_it() {
        use arrow::datatypes::{DataType, Field, Schema};

        let list = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));
        let table = |d_nullable: bool| -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("d", DataType::Decimal128(10, 2), d_nullable),
                Field::new("a", list.clone(), true),
            ]))
        };
        let decode = |schema: SchemaRef,
                      key: &'static [&'static str],
                      op: &'static str,
                      before: Option<(f64, &'static [f64])>,
                      after: Option<(f64, &'static [f64])>| async move {
            let (avro_schema, datum) = datum_with_rows(op, before, after);
            let options = AvroDecodeOptions {
                avro_schema_json: Some(avro_schema),
                ..Default::default()
            };
            let key: Vec<String> = key.iter().map(ToString::to_string).collect();
            avro_body_to_change_batch(&schema, &key, &datum, &options)
                .await
                .map(|batch| {
                    arrow::util::pretty::pretty_format_batches(&[batch.data_batch()])
                        .expect("the row formats")
                        .to_string()
                })
                .map_err(|err| err.to_string())
        };
        let not_finite = "column 'd' is declared `Decimal128(10, 2)`, but a change event carries a number that is not finite for it. Send a JSON number, or a decimal as Debezium encodes it (a base64 string, or an object with `scale` and `value`), or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest";
        let nan_row = Some((f64::NAN, &[1.5][..]));
        let finite_row = Some((2.5, &[1.5][..]));

        // A delete reads the whole of `before`, with a primary key and
        // without one, where the column is nullable and where it is required.
        for nullable in [true, false] {
            for key in [&["id"][..], &[]] {
                assert_eq!(
                    decode(table(nullable), key, "d", nan_row, None).await,
                    Err(not_finite.to_string()),
                    "{nullable} {key:?}"
                );
            }
        }
        // An update by key is applied from `after`.
        assert_eq!(
            decode(table(false), &["id"], "u", nan_row, finite_row)
                .await
                .as_deref(),
            Ok("+----+------+-------+\n\
                | id | d    | a     |\n\
                +----+------+-------+\n\
                | 7  | 2.50 | [1.5] |\n\
                +----+------+-------+")
        );
        // What is stored is always read: `after`, of a create, an update and
        // a snapshot read.
        for op in ["c", "u", "r"] {
            assert_eq!(
                decode(table(true), &["id"], op, finite_row, nan_row).await,
                Err(not_finite.to_string()),
                "{op}"
            );
        }
        // A delete does not read `after`, with or without a primary key.
        assert_eq!(
            decode(table(true), &["id"], "d", finite_row, nan_row)
                .await
                .as_deref(),
            Ok("+----+------+-------+\n\
                | id | d    | a     |\n\
                +----+------+-------+\n\
                | 7  | 2.50 | [1.5] |\n\
                +----+------+-------+")
        );
        assert_eq!(
            decode(table(true), &[], "d", finite_row, nan_row)
                .await
                .as_deref(),
            Ok("+----+------+-------+\n\
                | id | d    | a     |\n\
                +----+------+-------+\n\
                | 7  | 2.50 | [1.5] |\n\
                +----+------+-------+")
        );
        // A create does not read `before`, with or without a primary key.
        for key in [&["id"][..], &[]] {
            assert_eq!(
                decode(table(true), key, "c", nan_row, finite_row)
                    .await
                    .as_deref(),
                Ok("+----+------+-------+\n\
                    | id | d    | a     |\n\
                    +----+------+-------+\n\
                    | 7  | 2.50 | [1.5] |\n\
                    +----+------+-------+"),
                "{key:?}"
            );
        }
        // Without a primary key an update reads the whole of `before`.
        assert_eq!(
            decode(table(true), &[], "u", nan_row, finite_row).await,
            Err(not_finite.to_string())
        );
    }

    /// A date, time or timestamp is a count the decoder cannot tell from any
    /// other, so one of another kind than its column is refused, alone and in an
    /// array. An integer without a logical type stays as it is.
    #[test]
    fn an_avro_time_of_another_kind_than_its_column_is_refused() {
        let time = DataType::Time64(TimeUnit::Microsecond);
        let stamp = DataType::Timestamp(TimeUnit::Microsecond, None);
        let kind = |found| Err(UnexpectedValue::JsonType(found));
        for (value, column, expected) in [
            (AvroValue::Date(1_000), &time, kind("a date")),
            (AvroValue::Date(1_000), &stamp, kind("a date")),
            (AvroValue::TimeMillis(1_000), &stamp, kind("a time of day")),
            (AvroValue::TimeMicros(1_000), &stamp, kind("a time of day")),
            (
                AvroValue::TimestampMillis(1_000),
                &time,
                kind("a timestamp"),
            ),
            (
                AvroValue::LocalTimestampMicros(1_000),
                &time,
                kind("a timestamp"),
            ),
            (
                AvroValue::TimestampMillis(i64::MAX),
                &stamp,
                Err(UnexpectedValue::IntegerOutOfRange),
            ),
            (AvroValue::TimeMillis(1_000), &time, Ok(1_000_000)),
            (AvroValue::TimestampMillis(-1), &stamp, Ok(-1_000)),
            (AvroValue::Long(1_000), &time, Ok(1_000)),
            (AvroValue::Date(1_000), &DataType::Date32, Ok(1_000)),
            (AvroValue::Int(1_000), &DataType::Date32, Ok(1_000)),
            (
                AvroValue::TimestampMillis(1_000),
                &DataType::Date32,
                kind("a timestamp"),
            ),
            (
                AvroValue::TimeMillis(1_000),
                &DataType::Date32,
                kind("a time of day"),
            ),
            (AvroValue::TimeMillis(1_000), &DataType::Int64, Ok(1_000)),
        ] {
            let convert = |value: &AvroValue, column: &DataType| {
                let mut json = super::avro_to_json(value).expect("JSON");
                super::to_column_unit(value, &mut json, column).map(|()| json)
            };
            let one = convert(&AvroValue::Union(1, Box::new(value.clone())), column);
            let list = DataType::List(Arc::new(Field::new("item", column.clone(), true)));
            let null = AvroValue::Union(0, Box::new(AvroValue::Null));
            let many = convert(&AvroValue::Array(vec![null, value.clone()]), &list);
            match expected {
                Ok(count) => {
                    assert_eq!(one, Ok(serde_json::json!(count)), "{value:?} in {column}");
                    assert_eq!(many, Ok(serde_json::json!([null, count])));
                }
                Err(found) => {
                    assert_eq!(one, Err((found, false)), "{value:?} in {column}");
                    assert_eq!(many, Err((found, true)), "{value:?} in {column}[]");
                }
            }
        }
    }

    /// An Avro time or timestamp counts in the unit of its Avro type, whatever
    /// unit its column has, in a column and in an array.
    #[tokio::test]
    async fn a_time_is_read_in_the_unit_of_its_avro_type() {
        // 12:34:56.789, and 2026-11-18T21:00:00.123Z.
        const TIME_MS: i64 = 45_296_789;
        const STAMP_MS: i64 = 1_795_035_600_123;
        let time = |unit| match unit {
            TimeUnit::Millisecond => DataType::Time32(unit),
            _ => DataType::Time64(unit),
        };
        let stamp = |unit| DataType::Timestamp(unit, None);
        let millis_and_micros = [TimeUnit::Millisecond, TimeUnit::Microsecond];
        let cases = [
            ("int", "time-millis", 1, time(TimeUnit::Millisecond)),
            ("int", "time-millis", 1, time(TimeUnit::Microsecond)),
            ("long", "time-micros", 1_000, time(TimeUnit::Millisecond)),
            ("long", "time-micros", 1_000, time(TimeUnit::Microsecond)),
        ]
        .into_iter()
        .map(|(ty, logical, factor, column)| (ty, logical, TIME_MS * factor, column))
        .chain(
            [
                ("timestamp-millis", 1),
                ("timestamp-micros", 1_000),
                ("local-timestamp-millis", 1),
                ("local-timestamp-micros", 1_000),
            ]
            .into_iter()
            .flat_map(|(logical, factor)| {
                millis_and_micros.map(|unit| ("long", logical, STAMP_MS * factor, stamp(unit)))
            }),
        );
        for (ty, logical, sent, column) in cases {
            let avro_type = format!(r#"{{"type": "{ty}", "logicalType": "{logical}"}}"#);
            let schema = format!(
                r#"{{"type": "record", "name": "Envelope", "fields": [
                    {{"name": "after", "type": {{"type": "record", "name": "Value", "fields": [
                        {{"name": "id", "type": "long"}},
                        {{"name": "t", "type": ["null", {avro_type}]}},
                        {{"name": "a", "type": {{"type": "array", "items": ["null", {avro_type}]}}}}
                    ]}}}},
                    {{"name": "op", "type": "string"}}
                ]}}"#
            );
            // Avro writes a number as a zigzag varint: here `id`, then `t` and
            // the one-element array `a`, each value after its union branch.
            let varint = |number: i64| {
                let mut rest = u64::try_from(number).expect("not negative") << 1;
                let mut bytes = Vec::new();
                while rest > 0x7F {
                    bytes.push(u8::try_from(rest & 0x7F).expect("7 bits") | 0x80);
                    rest >>= 7;
                }
                bytes.push(u8::try_from(rest).expect("7 bits"));
                bytes
            };
            let datum = [
                varint(7),
                varint(1),
                varint(sent),
                varint(1),
                varint(1),
                varint(sent),
                varint(0),
                varint(1),
                b"c".to_vec(),
            ]
            .concat();
            let table: SchemaRef = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("t", column.clone(), true),
                Field::new(
                    "a",
                    DataType::List(Arc::new(Field::new("item", column.clone(), true))),
                    true,
                ),
            ]));
            let options = AvroDecodeOptions {
                avro_schema_json: Some(schema),
                ..Default::default()
            };
            let batch = avro_body_to_change_batch(&table, &["id".to_string()], &datum, &options)
                .await
                .expect("decodes");
            let row = batch.data_batch();
            let print = |column: usize| {
                arrow::util::display::array_value_to_string(row.column(column), 0)
                    .expect("printable")
            };
            let expected = if logical.starts_with("time-") {
                "12:34:56.789"
            } else {
                "2026-11-18T21:00:00.123"
            };
            assert_eq!(print(1), expected, "{logical} in {column}");
            assert_eq!(
                print(2),
                format!("[{expected}]"),
                "{logical} in a list of {column}"
            );
        }
    }

    /// A delete is applied from the whole of `before`, as it is from JSON. So
    /// a float that is not finite in a place of `before` that no float is read
    /// from refuses the delete, whatever its key.
    #[tokio::test]
    async fn an_avro_delete_reads_its_whole_before() {
        use arrow::datatypes::{DataType, Field, Schema};

        // `a` is an array of integers, so a float in it is misplaced.
        let table: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("d", DataType::Float64, false),
            Field::new(
                "a",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
        ]));
        let delete = |key: &'static str| {
            let table = Arc::clone(&table);
            async move {
                let (avro_schema, datum) = datum_with_rows("d", Some((2.5, &[f64::NAN])), None);
                let options = AvroDecodeOptions {
                    avro_schema_json: Some(avro_schema),
                    ..Default::default()
                };
                avro_body_to_change_batch(&table, &[key.to_string()], &datum, &options)
                    .await
                    .map(|batch| {
                        arrow::util::pretty::pretty_format_batches(&[batch.data_batch()])
                            .expect("the row formats")
                            .to_string()
                    })
                    .map_err(|err| err.to_string())
            }
        };

        // An integer key and a float key: `a` is read for both.
        for key in ["id", "d"] {
            let err = delete(key)
                .await
                .expect_err("the whole image of a delete is read");
            assert!(
                err.starts_with("column 'a' is declared `List<Int64>`, but a change event carries a number that is not finite in its array."),
                "{key}: {err}"
            );
        }
    }

    /// A float is read from a floating-point column's value and from each
    /// element of an array of them. In any other place of a row a float that
    /// is not finite is misplaced: in a column of another type, inside a
    /// record, a map or a nested array, and through any depth of unions.
    #[test]
    fn a_non_finite_float_is_misplaced_wherever_a_float_is_not_read() {
        use arrow::datatypes::{DataType, Field};

        let nan = || AvroValue::Double(f64::NAN);
        let inf = || AvroValue::Float(f32::INFINITY);
        let union = |value: AvroValue| AvroValue::Union(1, Box::new(value));
        let record = |value: AvroValue| {
            AvroValue::Record(vec![
                ("scale".to_string(), AvroValue::Int(0)),
                ("value".to_string(), value),
            ])
        };
        let map = |value: AvroValue| AvroValue::Map(HashMap::from([("k".to_string(), value)]));
        let list = |item: DataType| DataType::List(Arc::new(Field::new("item", item, true)));
        let misplaced = |value: &AvroValue, data_type: DataType| {
            let json = super::avro_to_json(value).expect("the value has a JSON form");
            super::misread_float(value, &json, &Field::new("c", data_type, true)).map(
                |(found, in_array)| {
                    assert_eq!(found, "a number that is not finite");
                    in_array
                },
            )
        };

        // Read as the float it is.
        for data_type in [DataType::Float64, DataType::Float32] {
            assert_eq!(misplaced(&nan(), data_type.clone()), None);
            assert_eq!(misplaced(&union(union(inf())), data_type.clone()), None);
            let floats = AvroValue::Array(vec![nan(), union(inf()), AvroValue::Double(1.5)]);
            assert_eq!(misplaced(&floats, list(data_type.clone())), None);
            assert_eq!(misplaced(&union(floats), list(data_type)), None);
        }
        // A finite float is never misplaced, wherever it is.
        let finite = AvroValue::Array(vec![record(AvroValue::Double(1.5)), AvroValue::Float(2.5)]);
        assert_eq!(misplaced(&finite, list(DataType::Utf8)), None);
        assert_eq!(misplaced(&AvroValue::Double(1.5), DataType::Utf8), None);

        // Another column type.
        for data_type in [
            DataType::Utf8,
            DataType::Int64,
            DataType::Binary,
            DataType::Decimal128(18, 0),
            list(DataType::Float64),
        ] {
            assert_eq!(
                misplaced(&nan(), data_type.clone()),
                Some(false),
                "{data_type}"
            );
            assert_eq!(misplaced(&union(union(inf())), data_type), Some(false));
        }
        // Inside a record or a map, which a decimal column reads `value` from
        // as base64 (`Infinity` is valid base64), and a float column does not
        // read at all.
        for data_type in [
            DataType::Decimal128(18, 0),
            DataType::Float64,
            DataType::Utf8,
        ] {
            assert_eq!(
                misplaced(&record(inf()), data_type.clone()),
                Some(false),
                "{data_type}"
            );
            assert_eq!(
                misplaced(&union(map(nan())), data_type.clone()),
                Some(false)
            );
            assert_eq!(
                misplaced(&map(record(union(nan()))), data_type),
                Some(false)
            );
        }
        // An element of an array whose elements are not floats, and a nested
        // place inside an array of floats.
        let with_nan = AvroValue::Array(vec![AvroValue::Double(1.5), union(nan())]);
        assert_eq!(misplaced(&with_nan, list(DataType::Utf8)), Some(true));
        assert_eq!(misplaced(&with_nan, list(DataType::Int64)), Some(true));
        let nested = AvroValue::Array(vec![AvroValue::Array(vec![nan()])]);
        assert_eq!(misplaced(&nested, list(DataType::Float64)), Some(true));
        let in_record = AvroValue::Array(vec![AvroValue::Double(1.5), record(inf())]);
        assert_eq!(misplaced(&in_record, list(DataType::Float32)), Some(true));
        // An array for a column that is not a list.
        assert_eq!(misplaced(&with_nan, DataType::Utf8), Some(false));
        assert_eq!(misplaced(&with_nan, DataType::Float64), Some(false));
    }

    /// Avro text or bytes is not a float. Where the JSON of one is a string
    /// that names a float that is not finite (the six bytes `22 77 e2 9e 2b
    /// 72` are `Infinity` in base64), a floating-point column would read the
    /// float from it, so it is refused as the string it is. Any other text is
    /// left for the decoder to refuse, and nothing is refused for a column
    /// that reads text.
    #[test]
    fn text_that_names_a_non_finite_float_is_not_read_as_one() {
        use arrow::datatypes::{DataType, Field};

        let infinity_in_base64 = vec![0x22, 0x77, 0xe2, 0x9e, 0x2b, 0x72];
        let union = |value: AvroValue| AvroValue::Union(1, Box::new(value));
        let list = |item: DataType| DataType::List(Arc::new(Field::new("item", item, true)));
        let misread = |value: &AvroValue, data_type: DataType| {
            let json = super::avro_to_json(value).expect("the value has a JSON form");
            super::misread_float(value, &json, &Field::new("c", data_type, true))
        };
        let texts = [
            AvroValue::String("NaN".into()),
            AvroValue::String("Infinity".into()),
            AvroValue::String("-Infinity".into()),
            AvroValue::Enum(0, "NaN".into()),
            AvroValue::Bytes(infinity_in_base64.clone()),
            AvroValue::Fixed(6, infinity_in_base64),
        ];
        assert_eq!(
            super::avro_to_json(&texts[4]).expect("bytes have a JSON form"),
            serde_json::json!("Infinity")
        );
        for text in &texts {
            for data_type in [DataType::Float64, DataType::Float32] {
                assert_eq!(
                    misread(text, data_type.clone()),
                    Some(("a string", false)),
                    "{text:?}"
                );
                assert_eq!(
                    misread(&union(text.clone()), data_type.clone()),
                    Some(("a string", false))
                );
                let items = AvroValue::Array(vec![AvroValue::Double(1.5), union(text.clone())]);
                assert_eq!(misread(&items, list(data_type)), Some(("a string", true)));
            }
            // A column that reads text reads this text.
            for data_type in [DataType::Utf8, DataType::Binary] {
                assert_eq!(misread(text, data_type.clone()), None, "{text:?}");
                let items = AvroValue::Array(vec![text.clone()]);
                assert_eq!(misread(&items, list(data_type)), None);
            }
        }
        // Text that names no float is the decoder's to refuse, by its own rule.
        for other in ["nan", "inf", "1.5", "", " NaN"] {
            let text = AvroValue::String(other.into());
            assert_eq!(misread(&text, DataType::Float64), None, "{other:?}");
        }
    }

    /// The same on the wire, with the rows of a real Avro datum: a float
    /// column refuses the text `NaN` and the bytes whose base64 is
    /// `Infinity`, and stores the float that a float writes. A nested float
    /// that is not finite is refused for a decimal column, which would read
    /// `Infinity` as base64, and a row sent as a map is read like a record.
    #[tokio::test]
    async fn a_float_column_reads_a_float_only_from_an_avro_float() {
        use arrow::datatypes::{DataType, Field, Schema};

        // `after` is a map, so each column's value may be of any of the types.
        let schema = r#"{
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "after", "type": ["null", {"type": "map", "values": [
                    "null", "long", "double", "string", "bytes",
                    {"type": "record", "name": "VariableScaleDecimal", "fields": [
                        {"name": "scale", "type": "int"},
                        {"name": "value", "type": "double"}
                    ]}
                ]}], "default": null},
                {"name": "op", "type": "string"}
            ]
        }"#;
        let avro_schema = AvroSchema::parse_str(schema).expect("schema");
        let table: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ratio", DataType::Float64, true),
            Field::new("amount", DataType::Decimal128(18, 0), true),
        ]));
        let decode = |ratio: AvroValue, amount: AvroValue| {
            let avro_schema = avro_schema.clone();
            let table = Arc::clone(&table);
            async move {
                let row = AvroValue::Map(HashMap::from([
                    (
                        "id".to_string(),
                        AvroValue::Union(1, Box::new(AvroValue::Long(7))),
                    ),
                    ("ratio".to_string(), ratio),
                    ("amount".to_string(), amount),
                ]));
                let mut record = Record::new(&avro_schema).expect("record");
                record.put("after", AvroValue::Union(1, Box::new(row)));
                record.put("op", AvroValue::String("c".into()));
                let datum = to_avro_datum(&avro_schema, record).expect("datum");
                let options = AvroDecodeOptions {
                    avro_schema_json: Some(schema.to_string()),
                    ..Default::default()
                };
                avro_body_to_change_batch(&table, &["id".to_string()], &datum, &options)
                    .await
                    .map(|batch| {
                        arrow::util::pretty::pretty_format_batches(&[batch.data_batch()])
                            .expect("the row formats")
                            .to_string()
                    })
                    .map_err(|err| err.to_string())
            }
        };
        let null = || AvroValue::Union(0, Box::new(AvroValue::Null));
        let double = |value: f64| AvroValue::Union(2, Box::new(AvroValue::Double(value)));
        let string = |value: &str| AvroValue::Union(3, Box::new(AvroValue::String(value.into())));
        let bytes = |value: &[u8]| AvroValue::Union(4, Box::new(AvroValue::Bytes(value.to_vec())));
        let a_string = "column 'ratio' is declared `Float64`, but a change event carries a string for it. Send a JSON number, or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest";

        assert_eq!(
            decode(double(f64::INFINITY), null()).await.as_deref(),
            Ok("+----+-------+--------+\n\
                | id | ratio | amount |\n\
                +----+-------+--------+\n\
                | 7  | inf   |        |\n\
                +----+-------+--------+")
        );
        assert_eq!(
            decode(string("NaN"), null()).await,
            Err(a_string.to_string())
        );
        assert_eq!(
            decode(bytes(&[0x22, 0x77, 0xe2, 0x9e, 0x2b, 0x72]), null()).await,
            Err(a_string.to_string())
        );
        // The decimal `{scale: 0, value: +Infinity}`: `Infinity` is base64 of
        // six bytes, which a decimal column would store as a number.
        let decimal = AvroValue::Union(
            5,
            Box::new(AvroValue::Record(vec![
                ("scale".to_string(), AvroValue::Int(0)),
                ("value".to_string(), AvroValue::Double(f64::INFINITY)),
            ])),
        );
        assert_eq!(
            decode(double(1.5), decimal).await,
            Err("column 'amount' is declared `Decimal128(18, 0)`, but a change event carries a number that is not finite for it. Send a JSON number, or a decimal as Debezium encodes it (a base64 string, or an object with `scale` and `value`), or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest".to_string())
        );
    }

    /// A row sent as an Avro map is checked column by column like a record:
    /// a delete whose text key the float would name is refused.
    #[test]
    fn a_row_sent_as_a_map_is_checked_like_a_record() {
        use arrow::datatypes::{DataType, Field, Schema};

        let columns = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("ratio", DataType::Float64, true),
        ]);
        let key = ["id".to_string()];
        let table = super::Table {
            columns: &columns,
            primary_key: &key,
        };
        let row = |id: AvroValue| {
            AvroValue::Union(
                1,
                Box::new(AvroValue::Map(HashMap::from([
                    ("id".to_string(), id),
                    ("ratio".to_string(), AvroValue::Double(f64::NEG_INFINITY)),
                ]))),
            )
        };
        let err =
            super::avro_row_to_json(&row(AvroValue::Double(f64::INFINITY)), Some(table), &|_| {
                true
            })
            .expect_err("a text key is not read from a float");
        assert!(
            err.to_string().starts_with("column 'id' is declared `Utf8`, but a change event carries a number that is not finite for it."),
            "{err}"
        );
        let json =
            super::avro_row_to_json(&row(AvroValue::String("k".into())), Some(table), &|_| true)
                .expect("a float column reads the float");
        assert_eq!(json, serde_json::json!({"id": "k", "ratio": "-Infinity"}));
        // A table with two columns of one name reads the value into both, so
        // it is checked against both, whichever comes first.
        for types in [
            [DataType::Utf8, DataType::Float64],
            [DataType::Float64, DataType::Utf8],
        ] {
            let [first, second] = types;
            let columns = Schema::new(vec![
                Field::new("ratio", first, true),
                Field::new("ratio", second, true),
            ]);
            let table = super::Table {
                columns: &columns,
                primary_key: &[],
            };
            for (value, found) in [
                (AvroValue::String("NaN".into()), "a string"),
                (
                    AvroValue::Double(f64::INFINITY),
                    "a number that is not finite",
                ),
            ] {
                let row = AvroValue::Record(vec![("ratio".to_string(), value)]);
                let err = super::avro_row_to_json(&row, Some(table), &|_| true)
                    .expect_err("one of the two columns does not read the value");
                assert!(
                    err.to_string().contains(&format!("carries {found} for it")),
                    "{err}"
                );
            }
        }
        // Where the column is not read, the float is a null, never its name.
        let json =
            super::avro_row_to_json(&row(AvroValue::Double(f64::INFINITY)), Some(table), &|_| {
                false
            })
            .expect("a column that is not read refuses nothing");
        assert_eq!(json, serde_json::json!({"id": null, "ratio": "-Infinity"}));
    }

    /// The message of that refusal names the dataset's column and its type,
    /// and what the event carried, never the value's place in the Avro schema.
    #[test]
    fn a_non_finite_float_for_another_column_type_names_the_column() {
        use arrow::datatypes::{DataType, Field, Schema};

        let columns = Schema::new(vec![Field::new("note", DataType::Utf8, true)]);
        let table = super::Table {
            columns: &columns,
            primary_key: &[],
        };
        let row = AvroValue::Record(vec![(
            "note".to_string(),
            AvroValue::Union(1, Box::new(AvroValue::Double(f64::NAN))),
        )]);
        let err = super::avro_row_to_json(&row, Some(table), &|_| true)
            .expect_err("a text column is not read from a float");
        assert_eq!(
            err.to_string(),
            "column 'note' is declared `Utf8`, but a change event carries a number that is not finite for it. Send a JSON string, or declare the column with the type of the values the source sends. See: https://spiceai.org/docs/features/cdc/debezium-ingest"
        );
    }

    #[test]
    fn decode_budget_scales_with_the_body_between_the_floor_and_the_datum_limit() {
        let floor = http_body_limit::RATIO_CHECK_FLOOR_BYTES;
        let ceiling = max_allocation_bytes(DEFAULT_MAX_ALLOCATION_BYTES);
        let ratio = MAX_DECODED_BYTES_PER_BODY_BYTE;
        assert_eq!(decode_budget(1), floor);
        assert_eq!(decode_budget(floor / ratio), floor);
        assert_eq!(decode_budget(floor / ratio + 1), floor + ratio);
        assert_eq!(decode_budget(ceiling / ratio - 1), ceiling - ratio);
        assert_eq!(decode_budget(ceiling / ratio), ceiling);
        assert_eq!(decode_budget(usize::MAX), ceiling);
    }

    #[test]
    fn a_datum_decodes_within_the_budget_it_is_given() {
        let limit = 1000 * size_of::<AvroValue>();
        let nulls = AvroSchema::parse_str(r#"{"type": "array", "items": "null"}"#).expect("schema");
        let block = |count: i64| {
            let mut body = to_avro_datum(&AvroSchema::Long, AvroValue::Long(count)).expect("datum");
            body.push(0);
            body
        };
        let decoded = decode_with_max_allocation(&nulls, &mut &block(1000)[..], limit)
            .expect("1000 null items fit");
        assert_eq!(decoded, AvroValue::Array(vec![AvroValue::Null; 1000]));
        let refused = decode_with_max_allocation(&nulls, &mut &block(1001)[..], limit)
            .expect_err("1001 null items do not fit");
        assert_eq!(
            refused.to_string(),
            format!(
                "Unable to allocate {} bytes (maximum allowed: {limit})",
                1001 * size_of::<AvroValue>()
            )
        );

        let string = |len: usize| {
            to_avro_datum(&AvroSchema::String, AvroValue::String("x".repeat(len))).expect("datum")
        };
        let decoded =
            decode_with_max_allocation(&AvroSchema::String, &mut &string(limit)[..], limit)
                .expect("a string as long as the limit fits");
        assert_eq!(decoded, AvroValue::String("x".repeat(limit)));
        let refused =
            decode_with_max_allocation(&AvroSchema::String, &mut &string(limit + 1)[..], limit)
                .expect_err("a string longer than the limit does not fit");
        assert_eq!(
            refused.to_string(),
            format!(
                "Unable to allocate {} bytes (maximum allowed: {limit})",
                limit + 1
            )
        );
    }

    /// A body large enough to raise its budget past the floor decodes values
    /// past the floor.
    #[tokio::test]
    async fn decodes_an_event_past_the_floor_when_its_body_is_large_enough() {
        let schema = r#"{
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "after", "type": ["null", {
                    "type": "record", "name": "Value",
                    "fields": [{"name": "readings", "type": {"type": "array", "items": "long"}}]
                }], "default": null},
                {"name": "op", "type": "string"}
            ]
        }"#;
        let readings = http_body_limit::RATIO_CHECK_FLOOR_BYTES / size_of::<AvroValue>() + 1;
        let avro_schema = AvroSchema::parse_str(schema).expect("schema");
        let mut record = Record::new(&avro_schema).expect("record");
        record.put(
            "after",
            AvroValue::Union(
                1,
                Box::new(AvroValue::Record(vec![(
                    "readings".to_string(),
                    AvroValue::Array(vec![AvroValue::Long(1); readings]),
                )])),
            ),
        );
        record.put("op", AvroValue::String("c".into()));
        let datum = to_avro_datum(&avro_schema, record).expect("datum");

        let events = parse_avro_change_events(
            &datum,
            &AvroDecodeOptions {
                avro_schema_json: Some(schema.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("parse");
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].payload.after["readings"].as_array().map(Vec::len),
            Some(readings)
        );
    }

    /// Arrays and maps longer than the decoder reserves up front still decode
    /// whole, item for item.
    #[tokio::test]
    async fn decodes_arrays_and_maps_longer_than_the_up_front_reservation() {
        let schema = r#"{
            "type": "record",
            "name": "Envelope",
            "fields": [
                {"name": "after", "type": ["null", {
                    "type": "record", "name": "Value",
                    "fields": [
                        {"name": "id", "type": "long"},
                        {"name": "tags", "type": {"type": "array", "items": "string"}},
                        {"name": "attrs", "type": {"type": "map", "values": "long"}}
                    ]
                }], "default": null},
                {"name": "op", "type": "string"}
            ]
        }"#;
        let items = 3_000_i64;
        let tags: Vec<String> = (0..items).map(|i| format!("t{i}")).collect();
        let attrs: HashMap<String, i64> = (0..items).map(|i| (format!("k{i}"), i * 7)).collect();

        let avro_schema = AvroSchema::parse_str(schema).expect("schema");
        let mut record = Record::new(&avro_schema).expect("record");
        record.put(
            "after",
            AvroValue::Union(
                1,
                Box::new(AvroValue::Record(vec![
                    ("id".to_string(), AvroValue::Long(1)),
                    (
                        "tags".to_string(),
                        AvroValue::Array(tags.iter().cloned().map(AvroValue::String).collect()),
                    ),
                    (
                        "attrs".to_string(),
                        AvroValue::Map(
                            attrs
                                .iter()
                                .map(|(k, v)| (k.clone(), AvroValue::Long(*v)))
                                .collect(),
                        ),
                    ),
                ])),
            ),
        );
        record.put("op", AvroValue::String("c".into()));
        let datum = to_avro_datum(&avro_schema, record).expect("datum");

        let events = parse_avro_change_events(
            &datum,
            &AvroDecodeOptions {
                avro_schema_json: Some(schema.to_string()),
                ..Default::default()
            },
        )
        .await
        .expect("parse");
        assert_eq!(events.len(), 1);
        let after = &events[0].payload.after;
        assert_eq!(after["id"], 1);
        assert_eq!(after["tags"], serde_json::json!(tags));
        assert_eq!(after["attrs"], serde_json::json!(attrs));
    }

    fn recursive_schema_name(schema_json: &str) -> String {
        match parse_schema(schema_json) {
            Err(Error::RecursiveSchema { name }) => name,
            Err(other) => panic!("expected a recursive schema error, got: {other}"),
            Ok(_) => panic!("recursive schema was accepted: {schema_json}"),
        }
    }

    #[test]
    fn rejects_self_reference_through_union() {
        let schema = r#"{"type": "record", "name": "Node", "fields": [
            {"name": "id", "type": "long"},
            {"name": "next", "type": ["null", "Node"]}
        ]}"#;
        assert_eq!(recursive_schema_name(schema), "Node");
    }

    #[test]
    fn rejects_self_reference_through_array_and_map() {
        let array = r#"{"type": "record", "name": "Tree", "fields": [
            {"name": "children", "type": {"type": "array", "items": "Tree"}}
        ]}"#;
        assert_eq!(recursive_schema_name(array), "Tree");

        let map = r#"{"type": "record", "name": "Tree", "fields": [
            {"name": "children", "type": {"type": "map", "values": "Tree"}}
        ]}"#;
        assert_eq!(recursive_schema_name(map), "Tree");
    }

    #[test]
    fn rejects_mutual_recursion() {
        let schema = r#"{"type": "record", "name": "A", "fields": [
            {"name": "b", "type": ["null", {"type": "record", "name": "B", "fields": [
                {"name": "a", "type": ["null", "A"]}
            ]}]}
        ]}"#;
        assert_eq!(recursive_schema_name(schema), "A");
    }

    #[test]
    fn rejects_self_reference_through_alias_in_namespace() {
        let schema = r#"{"type": "record", "name": "Node", "namespace": "cdc",
            "aliases": ["Link"], "fields": [
                {"name": "next", "type": ["null", "Link"]}
            ]}"#;
        assert_eq!(recursive_schema_name(schema), "cdc.Node");
    }

    #[tokio::test]
    async fn recursive_explicit_schema_is_rejected_before_decode() {
        let schema = r#"{"type": "record", "name": "Node", "fields": [
            {"name": "next", "type": ["null", "Node"]}
        ]}"#;
        let Err(err) = parse_avro_change_events(
            &[0],
            &AvroDecodeOptions {
                avro_schema_json: Some(schema.to_string()),
                ..Default::default()
            },
        )
        .await
        else {
            panic!("recursive schema was accepted");
        };
        assert!(
            matches!(&err, Error::RecursiveSchema { name } if name == "Node"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn accepts_flat_envelope_and_non_recursive_reuse() {
        let envelope = r#"{"type": "record", "name": "Envelope", "namespace": "pg.public.orders",
            "fields": [
                {"name": "before", "type": ["null", {"type": "record", "name": "Value", "fields": [
                    {"name": "id", "type": "long"},
                    {"name": "amount", "type": ["null", "double"], "default": null}
                ]}], "default": null},
                {"name": "after", "type": ["null", "Value"], "default": null},
                {"name": "source", "type": {"type": "record", "name": "Source",
                    "namespace": "io.debezium.connector.postgresql", "fields": [
                        {"name": "db", "type": "string"},
                        {"name": "table", "type": "string"},
                        {"name": "lsn", "type": ["null", "long"], "default": null}
                    ]}},
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": ["null", "long"], "default": null}
            ]}"#;
        let reuse = r#"{"type": "record", "name": "Outer", "fields": [
            {"name": "first", "type": {"type": "record", "name": "Point", "fields": [
                {"name": "x", "type": "long"}
            ]}},
            {"name": "second", "type": "Point"},
            {"name": "inner", "type": {"type": "record", "name": "Inner", "fields": [
                {"name": "points", "type": {"type": "array", "items": "Point"}},
                {"name": "by_key", "type": {"type": "map", "values": ["null", "Point"]}}
            ]}}
        ]}"#;
        for (schema, root) in [(envelope, "pg.public.orders.Envelope"), (reuse, "Outer")] {
            let parsed = parse_schema(schema).expect("non-recursive schema is accepted");
            assert_eq!(
                parsed.name().map(|name| name.fullname(None)).as_deref(),
                Some(root)
            );
        }
    }
}
