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

//! OTLP logs stored in a Cayenne `from: otlp:logs` dataset, read back with SQL.
//!
//! The oracle is the export itself: every row the table returns is compared, column by
//! column, with the log record it came from, rendered here independently of the receiver's
//! builders (hex with `format!`, attributes through `serde_json` with sorted keys). The
//! comparison covers a seeded mix of severities, every body kind, present, absent and
//! all-zero trace ids, records with no time, several resources and scopes, and exports large
//! enough to span several write batches. A restart must keep every acknowledged record and
//! serve it before the next export arrives.
//!
//! The dataset sets what a logs dataset needs today: `access: read_write`, the `timestamp`
//! time column, and Cayenne in file mode appending, with where Cayenne keeps its files.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use app::AppBuilder;
use arrow::array::AsArray;
use arrow::datatypes::{Int32Type, TimestampNanosecondType, UInt32Type};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsService;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::resource::v1::Resource;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use runtime::Runtime;
use spicepod::acceleration::Acceleration;
use spicepod::component::dataset::Dataset;
use spicepod::param::Params;

use crate::{
    RecordBatch, configure_test_datafusion, init_tracing,
    utils::{local_operator_context, register_test_connectors, run_query, runtime_ready_check},
};

const TABLE: &str = "otel_logs";

/// `from: otlp:logs` with the settings a logs dataset sets, and Cayenne's file locations.
fn logs_dataset(data_dir: &str, metadata_dir: &str) -> Dataset {
    let mut ds = Dataset::new("otlp:logs", TABLE.to_string());
    ds.access = spicepod::component::access::AccessMode::ReadWrite;
    ds.time_column = Some("timestamp".to_string());
    ds.time_format = Some(spicepod::component::dataset::TimeFormat::Timestamptz);
    ds.acceleration = Some(Acceleration {
        engine: Some("cayenne".to_string()),
        mode: Some(spicepod::acceleration::Mode::File),
        refresh_mode: Some(spicepod::acceleration::RefreshMode::Append),
        params: Some(Params::from_string_map(HashMap::from([
            ("cayenne_file_path".to_string(), data_dir.to_string()),
            ("cayenne_metadata_dir".to_string(), metadata_dir.to_string()),
        ]))),
        ..Acceleration::default()
    });
    ds
}

async fn start_runtime(ds: &Dataset) -> Arc<Runtime> {
    let app = AppBuilder::new("otel_logs")
        .with_dataset(ds.clone())
        .build();
    configure_test_datafusion();
    let rt = Arc::new(Runtime::builder().with_app(app).build().await);
    let cloned = Arc::clone(&rt);
    tokio::select! {
        () = tokio::time::sleep(Duration::from_mins(1)) => {
            panic!("timed out loading components");
        }
        () = cloned.load_components() => {}
    }
    runtime_ready_check(&rt).await;
    rt
}

/// Sends `request` through the same `LogsService::export` handler the gRPC receiver serves.
async fn export(rt: &Arc<Runtime>, request: ExportLogsServiceRequest) -> Result<(), anyhow::Error> {
    try_export(rt, request)
        .await
        .map_err(|status| anyhow::anyhow!("OTLP logs export failed: {status}"))
}

/// [`export`], with the status an exporter is answered with when the export is refused.
async fn try_export(
    rt: &Arc<Runtime>,
    request: ExportLogsServiceRequest,
) -> Result<(), tonic::Status> {
    let service =
        runtime::opentelemetry_logs::build_logs_service(rt.datafusion(), Some(Arc::downgrade(rt)));
    let response = local_operator_context()
        .scope(service.export(tonic::Request::new(request)))
        .await?
        .into_inner();
    match response.partial_success {
        None => Ok(()),
        Some(partial) => Err(tonic::Status::unknown(format!(
            "OTLP logs export reported a partial success: {partial:?}"
        ))),
    }
}

fn string(value: &str) -> AnyValue {
    AnyValue {
        value: Some(Value::StringValue(value.to_string())),
    }
}

fn kv(key: &str, value: AnyValue) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(value),
        key_strindex: 0,
    }
}

/// The expected JSON of an attribute value, built with `serde_json` rather than the
/// receiver's encoder.
fn expected_json(value: &AnyValue) -> serde_json::Value {
    match value.value.as_ref() {
        None | Some(Value::StringValueStrindex(_)) => serde_json::Value::Null,
        Some(Value::StringValue(s)) => serde_json::json!(s),
        Some(Value::BoolValue(b)) => serde_json::json!(b),
        Some(Value::IntValue(i)) => serde_json::json!(i),
        Some(Value::DoubleValue(d)) => serde_json::json!(d),
        Some(Value::BytesValue(b)) => {
            use base64::Engine;
            serde_json::json!({ "bytes": base64::engine::general_purpose::STANDARD.encode(b) })
        }
        Some(Value::ArrayValue(a)) => {
            serde_json::Value::Array(a.values.iter().map(expected_json).collect())
        }
        Some(Value::KvlistValue(kv)) => expected_attributes(&kv.values),
    }
}

fn expected_attributes(attributes: &[KeyValue]) -> serde_json::Value {
    // A BTreeMap sorts the keys; a later repeat of a key replaces the earlier one.
    let map: BTreeMap<String, serde_json::Value> = attributes
        .iter()
        .map(|kv| {
            (
                kv.key.clone(),
                kv.value
                    .as_ref()
                    .map_or(serde_json::Value::Null, expected_json),
            )
        })
        .collect();
    serde_json::Value::Object(map.into_iter().collect())
}

fn hex(bytes: &[u8]) -> Option<String> {
    use std::fmt::Write as _;
    (!bytes.iter().all(|b| *b == 0)).then(|| {
        bytes.iter().fold(String::new(), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
    })
}

/// One row as the table should return it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ExpectedRow {
    timestamp: Option<i64>,
    observed_timestamp: Option<i64>,
    severity_number: Option<i32>,
    severity_text: Option<String>,
    body: Option<String>,
    attributes: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    flags: Option<u32>,
    event_name: Option<String>,
    service_name: Option<String>,
    resource_attributes: Option<String>,
    resource_schema_url: Option<String>,
    scope_name: Option<String>,
    scope_version: Option<String>,
    scope_attributes: Option<String>,
    scope_schema_url: Option<String>,
}

fn non_empty(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_string())
}

fn expected_rows(request: &ExportLogsServiceRequest) -> Vec<ExpectedRow> {
    let mut rows = Vec::new();
    for resource_logs in &request.resource_logs {
        let resource = resource_logs
            .resource
            .as_ref()
            .map_or(&[][..], |r| r.attributes.as_slice());
        let service_name = resource
            .iter()
            .rev()
            .find(|kv| kv.key == "service.name")
            .and_then(
                |kv| match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                    Some(Value::StringValue(s)) => Some(s.clone()),
                    _ => None,
                },
            );
        for scope_logs in &resource_logs.scope_logs {
            let scope = scope_logs.scope.as_ref();
            for record in &scope_logs.log_records {
                // Every record in these exports has a time or an observed time; the
                // receive-time fallback is pinned by the receiver's unit tests.
                let time = if record.time_unix_nano == 0 {
                    record.observed_time_unix_nano
                } else {
                    record.time_unix_nano
                };
                let nanos = |t: u64| i64::try_from(t).expect("test times fit a timestamp");
                rows.push(ExpectedRow {
                    timestamp: Some(nanos(time)),
                    observed_timestamp: (record.observed_time_unix_nano != 0)
                        .then(|| nanos(record.observed_time_unix_nano)),
                    severity_number: (record.severity_number != 0)
                        .then_some(record.severity_number),
                    severity_text: non_empty(&record.severity_text),
                    body: record.body.as_ref().and_then(|b| match b.value.as_ref() {
                        None | Some(Value::StringValueStrindex(_)) => None,
                        Some(Value::StringValue(s)) => Some(s.clone()),
                        Some(_) => Some(expected_json(b).to_string()),
                    }),
                    attributes: Some(expected_attributes(&record.attributes).to_string()),
                    trace_id: hex(&record.trace_id),
                    span_id: hex(&record.span_id),
                    flags: Some(record.flags),
                    event_name: non_empty(&record.event_name),
                    service_name: service_name.clone(),
                    resource_attributes: Some(expected_attributes(resource).to_string()),
                    resource_schema_url: non_empty(&resource_logs.schema_url),
                    scope_name: scope.and_then(|s| non_empty(&s.name)),
                    scope_version: scope.and_then(|s| non_empty(&s.version)),
                    scope_attributes: Some(
                        expected_attributes(scope.map_or(&[][..], |s| s.attributes.as_slice()))
                            .to_string(),
                    ),
                    scope_schema_url: non_empty(&scope_logs.schema_url),
                });
            }
        }
    }
    rows
}

fn string_column(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("column {name}"))
        .as_string::<i32>()
        .iter()
        .map(|v| v.map(ToString::to_string))
        .collect()
}

fn actual_rows(batches: &[RecordBatch]) -> Vec<ExpectedRow> {
    let mut rows = Vec::new();
    for batch in batches {
        let timestamps = |name: &str| -> Vec<Option<i64>> {
            batch
                .column_by_name(name)
                .unwrap_or_else(|| panic!("column {name}"))
                .as_primitive::<TimestampNanosecondType>()
                .iter()
                .collect()
        };
        let time = timestamps("timestamp");
        let observed = timestamps("observed_timestamp");
        let severity: Vec<Option<i32>> = batch
            .column_by_name("severity_number")
            .expect("severity_number")
            .as_primitive::<Int32Type>()
            .iter()
            .collect();
        let flags: Vec<Option<u32>> = batch
            .column_by_name("flags")
            .expect("flags")
            .as_primitive::<UInt32Type>()
            .iter()
            .collect();
        let columns: HashMap<&str, Vec<Option<String>>> = [
            "severity_text",
            "body",
            "attributes",
            "trace_id",
            "span_id",
            "event_name",
            "service_name",
            "resource_attributes",
            "resource_schema_url",
            "scope_name",
            "scope_version",
            "scope_attributes",
            "scope_schema_url",
        ]
        .into_iter()
        .map(|name| (name, string_column(batch, name)))
        .collect();
        for i in 0..batch.num_rows() {
            let s = |name: &str| columns[name][i].clone();
            rows.push(ExpectedRow {
                timestamp: time[i],
                observed_timestamp: observed[i],
                severity_number: severity[i],
                severity_text: s("severity_text"),
                body: s("body"),
                attributes: s("attributes"),
                trace_id: s("trace_id"),
                span_id: s("span_id"),
                flags: flags[i],
                event_name: s("event_name"),
                service_name: s("service_name"),
                resource_attributes: s("resource_attributes"),
                resource_schema_url: s("resource_schema_url"),
                scope_name: s("scope_name"),
                scope_version: s("scope_version"),
                scope_attributes: s("scope_attributes"),
                scope_schema_url: s("scope_schema_url"),
            });
        }
    }
    rows
}

/// A seeded export of `records` log records over two resources and three scopes, starting
/// at `first_time` and using every body kind and id shape.
fn seeded_export(rng: &mut StdRng, first_time: u64, records: usize) -> ExportLogsServiceRequest {
    let bodies = |rng: &mut StdRng, i: usize| -> Option<AnyValue> {
        match rng.random_range(0..9) {
            0 => None,
            1 => Some(string("")),
            2 => Some(string(&format!(
                "request {i} failed: connection reset by peer"
            ))),
            3 => Some(AnyValue {
                value: Some(Value::IntValue(rng.random_range(-1_000..1_000))),
            }),
            4 => Some(AnyValue {
                value: Some(Value::DoubleValue(
                    f64::from(rng.random_range(0_u32..1_000)) / 8.0,
                )),
            }),
            5 => Some(AnyValue {
                value: Some(Value::BoolValue(rng.random_bool(0.5))),
            }),
            6 => Some(AnyValue {
                value: Some(Value::BytesValue(vec![rng.random(), rng.random()])),
            }),
            7 => Some(AnyValue {
                value: Some(Value::ArrayValue(ArrayValue {
                    values: vec![string("a"), string(&i.to_string())],
                })),
            }),
            _ => Some(AnyValue {
                value: Some(Value::KvlistValue(KeyValueList {
                    values: vec![kv("z", string("last")), kv("a", string(&i.to_string()))],
                })),
            }),
        }
    };
    let mut time = first_time;
    let mut next_record = |rng: &mut StdRng, i: usize| {
        time += 1;
        let no_time = rng.random_bool(0.1);
        LogRecord {
            time_unix_nano: if no_time { 0 } else { time },
            observed_time_unix_nano: if no_time || rng.random_bool(0.5) {
                time + 1_000
            } else {
                0
            },
            severity_number: rng.random_range(0..=24),
            severity_text: if rng.random_bool(0.8) {
                ["TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL"][rng.random_range(0..6)]
                    .to_string()
            } else {
                String::new()
            },
            body: bodies(rng, i),
            attributes: (0..rng.random_range(0..4))
                .map(|k| kv(&format!("attr.{k}"), string(&format!("v{i}"))))
                .collect(),
            dropped_attributes_count: 0,
            flags: rng.random_range(0..2),
            trace_id: match rng.random_range(0..3) {
                0 => Vec::new(),
                1 => vec![0; 16],
                _ => (0..16).map(|_| rng.random()).collect(),
            },
            span_id: match rng.random_range(0..3) {
                0 => Vec::new(),
                1 => vec![0; 8],
                _ => (0..8).map(|_| rng.random()).collect(),
            },
            event_name: if rng.random_bool(0.2) {
                "app.event".to_string()
            } else {
                String::new()
            },
        }
    };
    let scopes = [
        Some(InstrumentationScope {
            name: "app.logger".to_string(),
            version: "1.2".to_string(),
            attributes: vec![kv("scope.k", string("v"))],
            dropped_attributes_count: 0,
        }),
        None,
        Some(InstrumentationScope {
            name: "db".to_string(),
            version: String::new(),
            attributes: vec![],
            dropped_attributes_count: 0,
        }),
    ];
    let resources = [
        vec![
            kv("service.name", string("checkout")),
            kv("host.name", string("h1")),
        ],
        vec![
            kv("service.name", string("cart")),
            kv(
                "process.pid",
                AnyValue {
                    value: Some(Value::IntValue(42)),
                },
            ),
        ],
    ];
    let mut request = ExportLogsServiceRequest::default();
    let mut i = 0;
    // `records` spread over the 2 x 3 resource and scope slots, the first slots taking the
    // remainder.
    let slots = resources.len() * scopes.len();
    let mut slot = 0;
    for resource in resources {
        let mut scope_logs = Vec::new();
        for scope in &scopes {
            let n = records / slots + usize::from(slot < records % slots);
            slot += 1;
            let log_records = (0..n)
                .map(|_| {
                    i += 1;
                    next_record(rng, i)
                })
                .collect();
            scope_logs.push(ScopeLogs {
                scope: scope.clone(),
                log_records,
                schema_url: if scope.is_some() {
                    "https://opentelemetry.io/schemas/1.24.0".to_string()
                } else {
                    String::new()
                },
            });
        }
        request.resource_logs.push(ResourceLogs {
            resource: Some(Resource {
                attributes: resource,
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_logs,
            schema_url: "https://opentelemetry.io/schemas/1.26.0".to_string(),
        });
    }
    request
}

/// Rows in a total order over every column, so expected and actual compare as multisets.
fn sorted(mut rows: Vec<ExpectedRow>) -> Vec<ExpectedRow> {
    rows.sort();
    rows
}

const SELECT_ALL: &str = "SELECT timestamp, observed_timestamp, severity_number, \
    severity_text, body, attributes, trace_id, span_id, flags, event_name, service_name, \
    resource_attributes, resource_schema_url, scope_name, scope_version, scope_attributes, \
    scope_schema_url FROM otel_logs";

async fn stored_rows(rt: &Arc<Runtime>) -> Result<Vec<ExpectedRow>, anyhow::Error> {
    Ok(sorted(actual_rows(&run_query(rt, SELECT_ALL).await?)))
}

#[tokio::test]
async fn otlp_logs_round_trip_through_cayenne_and_survive_a_restart() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let seed: u64 = std::env::var("OTEL_LOGS_TEST_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x5eed_1095);
    eprintln!("seed = {seed}");
    let mut rng = StdRng::seed_from_u64(seed);

    let temp_dir = tempfile::tempdir()?;
    let data_dir = temp_dir.path().join("data").to_string_lossy().to_string();
    let metadata_dir = temp_dir
        .path()
        .join("metadata")
        .to_string_lossy()
        .to_string();
    let ds = logs_dataset(&data_dir, &metadata_dir);

    // Exports of 1 record, a typical SDK batch, and one past a write batch (8,192 rows).
    let exports: Vec<ExportLogsServiceRequest> = [1_usize, 512, 9_000]
        .into_iter()
        .enumerate()
        .map(|(n, records)| {
            seeded_export(
                &mut rng,
                1_700_000_000_000_000_000 + (n as u64) * 1_000_000,
                records,
            )
        })
        .collect();
    let expected = sorted(exports.iter().flat_map(expected_rows).collect());
    assert_eq!(expected.len(), 1 + 512 + 9_000);

    {
        register_test_connectors().await;
        let rt = start_runtime(&ds).await;

        // The schema is fixed, so the dataset is registered and queryable before any export.
        let before = stored_rows(&rt).await.map_err(|e| {
            anyhow::anyhow!("the logs dataset must be queryable before its first export: {e}")
        })?;
        assert_eq!(before, Vec::new());

        for request in exports {
            export(&rt, request).await?;
        }
        let actual = stored_rows(&rt).await?;
        assert_eq!(actual.len(), expected.len(), "row count");
        for (i, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
            assert_eq!(actual, expected, "row {i} (seed {seed})");
        }

        // The time column filters as a timestamp, with no conversion function.
        let cutoff = expected[expected.len() / 2].timestamp.expect("time");
        let in_range = expected
            .iter()
            .filter(|row| row.timestamp.is_some_and(|t| t >= cutoff))
            .count();
        let counted = run_query(
            &rt,
            &format!(
                "SELECT count(*) FROM otel_logs WHERE timestamp >= to_timestamp_nanos({cutoff})"
            ),
        )
        .await?;
        assert_eq!(
            counted[0]
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            i64::try_from(in_range).expect("fits"),
            "time-range count"
        );

        rt.shutdown().await;
        drop(rt);
    }

    // Every acknowledged record survives a restart and is served before the next export.
    {
        register_test_connectors().await;
        let rt = start_runtime(&ds).await;
        let actual = stored_rows(&rt).await?;
        assert_eq!(actual.len(), expected.len(), "row count after restart");
        assert!(
            actual == expected,
            "rows after restart differ (seed {seed})"
        );

        // And the restarted dataset still appends.
        let more = seeded_export(&mut rng, 1_800_000_000_000_000_000, 10);
        let mut expected_more = expected.clone();
        expected_more.extend(expected_rows(&more));
        export(&rt, more).await?;
        assert_eq!(stored_rows(&rt).await?, sorted(expected_more));

        rt.shutdown().await;
        drop(rt);
    }
    Ok(())
}

/// The logs queries read the JSON key columns of the logs dataset, and answer exactly
/// what the same functions answer over the stored JSON text.
///
/// The dataset's table is the accelerated table over the Cayenne accelerator's read/write
/// split, so the rewrite reaches the Cayenne table only when every layer in between lets
/// it through. Each query's plan must read a key column (`__cayenne_json_key`), and its
/// rows must equal the answer of `datafusion-functions-json` itself, run in a separate
/// session over the raw `attributes` and `resource_attributes` text read back from the
/// table.
#[tokio::test]
async fn json_key_rewrite_reaches_the_logs_dataset() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let mut rng = StdRng::seed_from_u64(0x5eed_1095);
    let temp_dir = tempfile::tempdir()?;
    let data_dir = temp_dir.path().join("data").to_string_lossy().to_string();
    let metadata_dir = temp_dir
        .path()
        .join("metadata")
        .to_string_lossy()
        .to_string();
    let rt = start_runtime(&logs_dataset(&data_dir, &metadata_dir)).await;
    export(
        &rt,
        seeded_export(&mut rng, 1_700_000_000_000_000_000, 2_000),
    )
    .await?;

    // The oracle: the raw columns in a plain session with the JSON functions registered.
    let raw = run_query(
        &rt,
        "SELECT attributes, resource_attributes, severity_text FROM otel_logs",
    )
    .await?;
    let schema = raw
        .first()
        .map(RecordBatch::schema)
        .ok_or_else(|| anyhow::anyhow!("the raw columns came back empty"))?;
    let mut oracle = datafusion::prelude::SessionContext::new();
    datafusion_functions_json::register_all(&mut oracle)?;
    oracle.register_table(
        TABLE,
        Arc::new(datafusion::datasource::MemTable::try_new(
            schema,
            vec![raw],
        )?),
    )?;

    let queries = [
        // Row by row: two keys of one JSON column, beside a plain column.
        "SELECT json_get_str(attributes, 'attr.0') AS a0, json_get_str(attributes, 'attr.2') AS a2, \
         severity_text FROM otel_logs ORDER BY a0 NULLS FIRST, a2 NULLS FIRST, severity_text NULLS FIRST",
        // Grouped, filtered, over the other JSON column, a string and an integer key.
        "SELECT json_get_str(resource_attributes, 'host.name') AS host, \
         json_get_int(resource_attributes, 'process.pid') AS pid, count(*) AS n FROM otel_logs \
         WHERE severity_text = 'ERROR' GROUP BY 1, 2 ORDER BY 1 NULLS FIRST, 2 NULLS FIRST",
        // A key in the filter and the JSON column itself in the output.
        "SELECT json_get_str(attributes, 'attr.1') AS a1, attributes FROM otel_logs \
         WHERE json_get_str(attributes, 'attr.0') IS NOT NULL ORDER BY a1 NULLS FIRST, attributes",
    ];
    for sql in queries {
        let plan = arrow::util::pretty::pretty_format_batches(
            &run_query(&rt, &format!("EXPLAIN {sql}")).await?,
        )?
        .to_string();
        assert!(
            plan.contains("__cayenne_json_key"),
            "the query does not read a JSON key column: {sql}\n{plan}"
        );
        let got = run_query(&rt, sql).await?;
        let want = oracle.sql(sql).await?.collect().await?;
        let render = |batches: &[RecordBatch]| -> Result<String, anyhow::Error> {
            let types = batches.first().map_or_default(|b| {
                format!(
                    "{:?}",
                    b.schema()
                        .fields()
                        .iter()
                        .map(|f| f.data_type().clone())
                        .collect::<Vec<_>>()
                )
            });
            Ok(format!(
                "{types}\n{}",
                arrow::util::pretty::pretty_format_batches(batches)?
            ))
        };
        let (got, want) = (render(&got)?, render(&want)?);
        assert!(
            want.lines().count() > 6,
            "the oracle's answer is too small to compare: {sql}\n{want}"
        );
        assert_eq!(got, want, "{sql}");
    }
    rt.shutdown().await;
    Ok(())
}

/// The logs dataset in the object-native location under `state`, where its exports are
/// acknowledged at an ingest log in the dataset's folder.
async fn runtime_with_ingest_log(state: &Path) -> Arc<Runtime> {
    let mut ds = logs_dataset("", "");
    if let Some(acceleration) = ds.acceleration.as_mut() {
        acceleration.params = None;
    }
    let app = AppBuilder::new("otel_logs")
        .with_runtime(spicepod::component::runtime::Runtime {
            params: HashMap::from([("cayenne_vnext".to_string(), "enabled".to_string())]),
            state: Some(spicepod::component::runtime::RuntimeState {
                location: format!("file://{}", state.display()),
                params: None,
            }),
            ..Default::default()
        })
        .with_dataset(ds)
        .build();
    configure_test_datafusion();
    Arc::new(Runtime::builder().with_app(app).build().await)
}

async fn start_runtime_with_ingest_log(state: &Path) -> Arc<Runtime> {
    let rt = runtime_with_ingest_log(state).await;
    let cloned = Arc::clone(&rt);
    tokio::select! {
        () = tokio::time::sleep(Duration::from_mins(1)) => {
            panic!("timed out loading components");
        }
        () = cloned.load_components() => {}
    }
    runtime_ready_check(&rt).await;
    rt
}

/// A segment write can fail after admission. Drive the OTLP handler through
/// that fault and check its answer and the recovered rows.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_wal_segment_write_reports_an_unknown_outcome() -> Result<(), anyhow::Error> {
    crate::utils::require_process_per_test(
        "the test changes the process file-size limit and signal handler",
    );
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let state = tempfile::tempdir()?;
    let rt = start_runtime_with_ingest_log(state.path()).await;
    let logs = ingest_log_dirs(state.path());
    assert_eq!(logs.len(), 1);
    assert!(logs[0].join("000000.seg").exists());
    let seed = 0x5eed_1072;
    eprintln!("seed = {seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let request = seeded_export(&mut rng, 1_700_000_000_000_000_000, 20);
    let expected = sorted(expected_rows(&request));
    assert_eq!(expected.len(), 20);

    let mut original_limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the pointers are valid, and nextest runs this test in its own process.
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &raw mut original_limit) },
        0
    );
    // SAFETY: SIG_IGN is a valid disposition and this test owns its process.
    let original_handler = unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    assert_ne!(original_handler, libc::SIG_ERR);
    let limited = libc::rlimit {
        rlim_cur: 20,
        rlim_max: original_limit.rlim_max,
    };
    // SAFETY: the limit is valid and this test owns its process.
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &raw const limited) },
        0
    );

    let receipt =
        tokio::time::timeout(Duration::from_secs(15), try_export(&rt, request.clone())).await;

    // SAFETY: these are the saved process settings from before the fault.
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &raw const original_limit) },
        0
    );
    // SAFETY: this restores the saved signal disposition in the same process.
    assert_ne!(
        unsafe { libc::signal(libc::SIGXFSZ, original_handler) },
        libc::SIG_ERR
    );

    let refused = receipt?.expect_err("the segment write must fail after admission");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert!(refused.message().contains("000000.seg"), "{refused}");
    assert!(
        refused.message().contains("the outcome is unknown"),
        "{refused}"
    );
    assert!(
        refused
            .message()
            .contains("retrying may duplicate its rows"),
        "{refused}"
    );

    rt.shutdown().await;
    drop(rt);
    let reopened = start_runtime_with_ingest_log(state.path()).await;
    assert_eq!(stored_rows(&reopened).await?, Vec::new());
    export(&reopened, request).await?;
    assert_eq!(stored_rows(&reopened).await?, expected);
    reopened.shutdown().await;
    Ok(())
}

async fn start_runtime_with_unreadable_ingest_log(
    state: &Path,
    expected_error: &str,
) -> Result<(Arc<Runtime>, tokio::task::JoinHandle<()>), anyhow::Error> {
    let rt = runtime_with_ingest_log(state).await;
    let cloned = Arc::clone(&rt);
    let loading = tokio::spawn(async move { cloned.load_components().await });
    let dataset = datafusion::common::TableReference::bare(TABLE);
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if rt
                .status()
                .get_dataset_status(&dataset)
                .is_some_and(|status| {
                    status
                        .error_message()
                        .is_some_and(|message| message.contains(expected_error))
                })
            {
                break;
            }
            anyhow::ensure!(
                !loading.is_finished(),
                "loading finished before {TABLE} reported {expected_error}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;
    anyhow::ensure!(!rt.status().is_ready(), "the damaged log reported ready");
    Ok((rt, loading))
}

/// The receiver accepts messages larger than one WAL record. Deny
/// creation of a second segment and require one intact staged commit.
/// Spicescript cannot inject a filesystem fault inside the WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oversized_export_never_leaves_a_retryable_prefix() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let state = tempfile::tempdir()?;
    let rt = start_runtime_with_ingest_log(state.path()).await;
    let seed = 0x5eed_1071;
    eprintln!("seed = {seed}");
    let mut rng = StdRng::seed_from_u64(seed);
    let first = seeded_export(&mut rng, 1_700_000_000_000_000_000, 20);
    let mut expected = expected_rows(&first);
    export(&rt, first).await?;
    let logs = ingest_log_dirs(state.path());
    assert_eq!(logs.len(), 1);
    let blocked = logs[0].join("000001.seg.tmp");
    let mut request = seeded_export(&mut rng, 1_800_000_000_000_000_000, 1024);
    for (i, record) in request
        .resource_logs
        .iter_mut()
        .flat_map(|r| &mut r.scope_logs)
        .flat_map(|scope| &mut scope.log_records)
        .enumerate()
    {
        record.body = Some(string(&format!("new{i:04}/{}", "x".repeat(70_000))));
    }
    expected.extend(expected_rows(&request));
    let expected = sorted(expected);
    assert_eq!(expected.len(), 1044);
    tokio::fs::create_dir(&blocked).await?;
    let receipt = export(&rt, request).await;
    tokio::fs::remove_dir(&blocked).await?;
    receipt?;
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    drop(rt);
    let reopened = start_runtime_with_ingest_log(state.path()).await;
    assert_eq!(stored_rows(&reopened).await?, expected);
    reopened.shutdown().await;
    Ok(())
}

/// Opening a second runtime with the same dataset name must leave the first
/// log open. Closing the first must not stop the second runtime's writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtimes_keep_separate_ingest_logs_for_the_same_dataset_name() -> Result<(), anyhow::Error>
{
    fn check_owner(state: &Path) -> Result<(), anyhow::Error> {
        let logs = ingest_log_dirs(state);
        assert_eq!(logs.len(), 1);
        let lock = std::fs::File::open(logs[0].join("LOCK"))?;
        assert!(matches!(
            lock.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        Ok(())
    }

    let _tracing = init_tracing(Some("integration=debug,info"));
    register_test_connectors().await;
    let left_dir = tempfile::tempdir()?;
    let right_dir = tempfile::tempdir()?;
    let mut rng = StdRng::seed_from_u64(0x5eed_3006);
    let left = start_runtime_with_ingest_log(left_dir.path()).await;
    let right = start_runtime_with_ingest_log(right_dir.path()).await;
    let first = seeded_export(&mut rng, 1_700_000_000_000_000_000, 20);
    let second = seeded_export(&mut rng, 1_800_000_000_000_000_000, 17);
    let left_rows = sorted(expected_rows(&first));
    let mut right_rows = expected_rows(&second);
    tokio::try_join!(export(&left, first), export(&right, second))?;
    check_owner(left_dir.path())?;
    check_owner(right_dir.path())?;
    assert_eq!(stored_rows(&left).await?, left_rows);
    assert_eq!(stored_rows(&right).await?, sorted(right_rows.clone()));
    left.shutdown().await;
    check_owner(right_dir.path())?;
    let third = seeded_export(&mut rng, 1_800_000_000_001_000_000, 13);
    right_rows.extend(expected_rows(&third));
    export(&right, third).await?;
    assert_eq!(stored_rows(&right).await?, sorted(right_rows));
    right.shutdown().await;
    Ok(())
}

const INGEST_LOG_DIR: &str = "ingest-wal";

/// The directories named `ingest-wal` under `dir`.
fn ingest_log_dirs(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next)
            .expect("list a directory")
            .flatten()
        {
            let path = entry.path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == INGEST_LOG_DIR) {
                    found.push(path);
                } else {
                    pending.push(path);
                }
            }
        }
    }
    found
}

/// Links the files under `from` into `to`, without any ingest log. A link, not a copy: a data
/// file is read only while it is the file the dataset wrote, which a copy is not.
fn link_without_ingest_log(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create a directory");
    for entry in std::fs::read_dir(from).expect("list a directory").flatten() {
        let (path, target) = (entry.path(), to.join(entry.file_name()));
        if path.is_dir() {
            if entry.file_name() != INGEST_LOG_DIR {
                link_without_ingest_log(&path, &target);
            }
        } else {
            std::fs::hard_link(&path, &target).expect("link a file");
        }
    }
}

/// The offset in a segment of an ingest log of the frame of record `record`. A record that is
/// acknowledged on its own starts a block of 4,096 bytes, with its number and, 20 bytes in, the
/// kind of a record (0).
fn record_frame(segment: &[u8], record: u64) -> usize {
    (4096..segment.len())
        .step_by(4096)
        .find(|at| {
            segment[*at..*at + 8] == record.to_le_bytes()
                && segment[*at + 20..*at + 24] == 0_u32.to_le_bytes()
        })
        .expect("the frame of the record")
}

/// A dataset stopped with one committed export and three more that its ingest log holds and
/// it has not committed, the second of which cannot be read.
struct UnreadableLog {
    _temp_dir: tempfile::TempDir,
    state: PathBuf,
    /// The file of the log that holds the three exports, and where a byte of the unreadable
    /// one was changed.
    segment: PathBuf,
    changed: u64,
    exports: Vec<ExportLogsServiceRequest>,
    rng: StdRng,
}

impl UnreadableLog {
    /// The rows of the exports numbered `which`, from 0.
    fn rows(&self, which: &[usize]) -> Vec<ExpectedRow> {
        sorted(
            which
                .iter()
                .flat_map(|n| expected_rows(&self.exports[*n]))
                .collect(),
        )
    }

    fn flip_changed_byte(&self) {
        self.flip_byte(self.changed);
    }

    /// Changes the byte at `at` of the log's first segment file, and back at the next call.
    fn flip_byte(&self, at: u64) {
        use std::io::{Read, Seek, SeekFrom, Write};
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.segment)
            .expect("open the segment");
        let mut byte = [0_u8];
        file.seek(SeekFrom::Start(at)).expect("seek");
        file.read_exact(&mut byte).expect("read the byte");
        byte[0] ^= 0x10;
        file.seek(SeekFrom::Start(at)).expect("seek");
        file.write_all(&byte).expect("write the byte");
        file.sync_all().expect("sync the segment");
    }

    /// The dataset's status while the log's file cannot be read.
    fn error(&self) -> String {
        format!(
            "Failed to replay the ingest log of dataset '{TABLE}' (cayenne), so 1 acknowledged export is not readable and queries and new exports to it are refused. Cause: record 3 of '{}' failed its checksum. Restore that file from a backup. Removing it can lose acknowledged exports. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            self.segment.display()
        )
    }

    fn query_error(&self) -> String {
        format!(
            "Failed to query dataset '{TABLE}' (cayenne): acknowledged ingest log record 3 of '{}' is unreadable, so a complete result cannot be returned. Restore the file from backup; new exports remain unavailable until recovery. See: https://spiceai.org/docs/components/data-accelerators/cayenne",
            self.segment.display()
        )
    }
}

/// Builds the state of [`UnreadableLog`] with real components. The dataset commits exports 2
/// to 4 and stops cleanly, so its log holds them, each proven acknowledged; its files are then
/// put back as they were after export 1, which is the state after a stop between the
/// acknowledgement of the three and their commit.
async fn unreadable_log(seed: u64) -> Result<UnreadableLog, anyhow::Error> {
    let mut rng = StdRng::seed_from_u64(seed);
    let temp_dir = tempfile::tempdir()?;
    let state = temp_dir.path().join("state");
    let snapshot = temp_dir.path().join("snapshot");
    let exports: Vec<ExportLogsServiceRequest> = (0..4_u64)
        .map(|n| seeded_export(&mut rng, 1_700_000_000_000_000_000 + n * 1_000_000, 20))
        .collect();

    register_test_connectors().await;
    let rt = start_runtime_with_ingest_log(&state).await;
    export(&rt, exports[0].clone()).await?;
    rt.shutdown().await;
    drop(rt);
    link_without_ingest_log(&state, &snapshot);

    let rt = start_runtime_with_ingest_log(&state).await;
    for request in &exports[1..] {
        export(&rt, request.clone()).await?;
    }
    rt.shutdown().await;
    drop(rt);

    let logs = ingest_log_dirs(&state);
    anyhow::ensure!(logs.len() == 1, "one ingest log, found {logs:?}");
    let kept_log = temp_dir.path().join("kept-log");
    std::fs::rename(&logs[0], &kept_log)?;
    std::fs::remove_dir_all(&state)?;
    std::fs::rename(&snapshot, &state)?;
    std::fs::rename(&kept_log, &logs[0])?;

    let segment = logs[0].join("000000.seg");
    let changed = record_frame(&std::fs::read(&segment)?, 3) as u64 + 40;
    let log = UnreadableLog {
        _temp_dir: temp_dir,
        state,
        segment,
        changed,
        exports,
        rng,
    };
    log.flip_changed_byte();
    Ok(log)
}

/// A log opened under a valid lease must refuse a new export while renewal is
/// suspended, even before a change of writer reaches the runtime.
#[tokio::test]
async fn an_open_ingest_log_observes_the_table_write_gate() -> Result<(), anyhow::Error> {
    use runtime_table::accelerated::AcceleratedTable;
    use runtime_table::accelerated::write::dual_write::{
        CayenneWriteTarget, extract_cayenne_write_target,
    };

    let _tracing = init_tracing(Some("integration=debug,info"));
    let dir = tempfile::tempdir()?;
    let mut rng = StdRng::seed_from_u64(0x5eed_3005);
    register_test_connectors().await;
    let rt = start_runtime_with_ingest_log(dir.path()).await;
    let first = seeded_export(&mut rng, 1_700_000_000_000_000_000, 20);
    let mut expected = expected_rows(&first);
    export(&rt, first).await?;
    assert_eq!(stored_rows(&rt).await?, sorted(expected.clone()));
    assert_eq!(ingest_log_dirs(dir.path()).len(), 1);

    let provider = rt
        .datafusion()
        .get_accelerated_table_provider(TABLE)
        .await?;
    let table = spice_table::find_layer::<AcceleratedTable>(
        provider.as_ref(),
        spice_table::LayerWalk::Read,
    )
    .ok_or_else(|| anyhow::anyhow!("no accelerated logs table"))?;
    let Some(CayenneWriteTarget::Staged(store)) =
        extract_cayenne_write_target(table.get_accelerator_ref())
    else {
        anyhow::bail!("no staged logs store");
    };
    let writer = store.table_provider();
    let gate = writer
        .downcast_ref::<cayenne::CayenneTableProvider>()
        .ok_or_else(|| anyhow::anyhow!("no Cayenne write target"))?
        .write_gate();
    assert!(gate.suspend());
    let next = seeded_export(&mut rng, 1_800_000_000_000_000_000, 20);
    let result = try_export(&rt, next.clone()).await;
    assert!(gate.is_suspended());
    gate.set(true);
    let refusal = result.expect_err("the suspended writer must refuse the export");
    assert_eq!(refusal.code(), tonic::Code::Unavailable);
    assert!(
        refusal.message().contains("writer lease is late"),
        "{refusal}"
    );
    assert_eq!(stored_rows(&rt).await?, sorted(expected.clone()));
    expected.extend(expected_rows(&next));
    export(&rt, next).await?;
    assert_eq!(stored_rows(&rt).await?, sorted(expected));
    rt.shutdown().await;
    Ok(())
}

/// A refresh may finish while the log is still opening. Even then, the first read
/// after readiness includes every export acknowledged before the restart.
#[tokio::test]
async fn ready_waits_for_ingest_log_replay() -> Result<(), anyhow::Error> {
    check_replay_readiness(false).await
}

#[tokio::test]
async fn ready_waits_for_ingest_log_replay_after_lock_timeout() -> Result<(), anyhow::Error> {
    check_replay_readiness(true).await
}

async fn check_replay_readiness(hold_past_timeout: bool) -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let log = unreadable_log(0x5eed_3004).await?;
    log.flip_changed_byte();
    let expected = log.rows(&[0, 1, 2, 3]);
    let lock = std::fs::File::open(log.segment.with_file_name("LOCK"))?;
    lock.try_lock()?;
    let rt = runtime_with_ingest_log(&log.state).await;
    let observe = async {
        let df = rt.datafusion();
        let provider = loop {
            if let Ok(provider) = df.get_accelerated_table_provider(TABLE).await {
                break provider;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        let table = spice_table::find_layer::<runtime_table::accelerated::AcceleratedTable>(
            provider.as_ref(),
            spice_table::LayerWalk::Read,
        )
        .ok_or_else(|| anyhow::anyhow!("no accelerated logs table"))?;
        // Wait for the refresh itself, so slow scheduling cannot hide an
        // early Ready. Exercise both a normal open and a failed first open.
        let refresh = table.refresher();
        let completion = refresh
            .refresh_completion()
            .ok_or_else(|| anyhow::anyhow!("no initial append refresh"))?;
        let outcome = tokio::time::timeout(Duration::from_secs(1), completion.any().wait()).await?;
        assert_eq!(
            outcome,
            runtime_table::accelerated::RefreshCompletionOutcome::Answered
        );
        assert!(refresh.initial_load_completed());
        if hold_past_timeout {
            // Require an actual failed open. No export arrives to prompt a
            // second attempt when we release the lock.
            let status = rt.status();
            let name = datafusion::common::TableReference::bare(TABLE);
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    assert!(!status.is_ready() && !status.is_ready_allowing_unhealthy());
                    if let Some(failure) = status.get_dataset_status(&name)
                        && failure
                            .error_message()
                            .is_some_and(|message| message.contains("is open as a log already"))
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await?;
        }
        let early = rt.status().is_ready() || rt.status().is_ready_allowing_unhealthy();
        let before = if early {
            Some(stored_rows(&rt).await?.len())
        } else {
            None
        };
        drop(lock);
        runtime_ready_check(&rt).await;
        Ok::<_, anyhow::Error>((before, stored_rows(&rt).await?))
    };
    let ((), observed) = tokio::time::timeout(Duration::from_mins(1), async {
        tokio::join!(Arc::clone(&rt).load_components(), observe)
    })
    .await?;
    let (before, first) = observed?;
    rt.shutdown().await;
    assert_eq!(
        before,
        None,
        "ready during replay, expected {} rows",
        expected.len()
    );
    assert_eq!(first, expected);
    Ok(())
}

/// Removing a file with acknowledged exports keeps the dataset unhealthy.
/// Restoring that file recovers every export and permits new ones.
#[tokio::test]
async fn a_missing_ingest_log_file_blocks_startup_until_it_is_restored() -> Result<(), anyhow::Error>
{
    let _tracing = init_tracing(Some("integration=debug,info"));
    let mut log = unreadable_log(0x5eed_3001).await?;
    let more = seeded_export(&mut log.rng, 1_800_000_000_000_000_000, 10);
    log.flip_changed_byte();
    let moved = log.state.join("000000.seg.unreadable");
    std::fs::rename(&log.segment, &moved)?;
    let (rt, loading) = start_runtime_with_unreadable_ingest_log(&log.state, "missing").await?;
    std::fs::rename(&moved, &log.segment)?;
    tokio::time::timeout(Duration::from_mins(1), loading).await??;
    runtime_ready_check(&rt).await;
    assert_eq!(stored_rows(&rt).await?, log.rows(&[0, 1, 2, 3]));
    export(&rt, more.clone()).await?;
    let expected = sorted(
        log.rows(&[0, 1, 2, 3])
            .into_iter()
            .chain(expected_rows(&more))
            .collect(),
    );
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    drop(rt);

    // Every acknowledged export survives restart and the dataset takes more.
    let rt = start_runtime_with_ingest_log(&log.state).await;
    assert_eq!(stored_rows(&rt).await?, expected);
    let last = seeded_export(&mut log.rng, 1_900_000_000_000_000_000, 5);
    export(&rt, last.clone()).await?;
    assert_eq!(
        stored_rows(&rt).await?,
        sorted(expected.into_iter().chain(expected_rows(&last)).collect())
    );
    rt.shutdown().await;
    Ok(())
}

/// Deliberately removing an unreadable file after recovery made a kept copy
/// discards only that export. All other acknowledged exports remain visible.
#[tokio::test]
async fn an_unreadable_ingest_log_file_is_reported_and_left_behind_once_moved_out()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let mut log = unreadable_log(0x5eed_3004).await?;
    let more = seeded_export(&mut log.rng, 1_800_000_000_000_000_000, 10);

    let (rt, loading) = start_runtime_with_unreadable_ingest_log(&log.state, &log.error()).await?;
    let moved = log.state.join("000000.seg.unreadable");
    std::fs::rename(&log.segment, &moved)?;
    tokio::time::timeout(Duration::from_mins(1), loading).await??;
    runtime_ready_check(&rt).await;
    assert_eq!(stored_rows(&rt).await?, log.rows(&[0, 1, 3]));
    export(&rt, more.clone()).await?;
    let expected = sorted(
        log.rows(&[0, 1, 3])
            .into_iter()
            .chain(expected_rows(&more))
            .collect(),
    );
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    drop(rt);

    let rt = start_runtime_with_ingest_log(&log.state).await;
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    Ok(())
}

/// A file of the ingest log whose header is damaged, with every record behind it whole, is read
/// by its records: the dataset reads every acknowledged export and takes exports as before.
#[tokio::test]
async fn an_ingest_log_file_with_a_damaged_header_loses_no_export() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let mut log = unreadable_log(0x5eed_3003).await?;
    let more = seeded_export(&mut log.rng, 1_800_000_000_000_000_000, 10);
    // The record is put right, and the header's stated first record is changed instead.
    log.flip_changed_byte();
    log.flip_byte(33);

    let rt = start_runtime_with_ingest_log(&log.state).await;
    assert_eq!(stored_rows(&rt).await?, log.rows(&[0, 1, 2, 3]));
    export(&rt, more.clone()).await?;
    let expected = sorted(
        log.rows(&[0, 1, 2, 3])
            .into_iter()
            .chain(expected_rows(&more))
            .collect(),
    );
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    drop(rt);

    let rt = start_runtime_with_ingest_log(&log.state).await;
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    Ok(())
}

/// Once the unreadable file of its ingest log is put right, the dataset reads every export of
/// it and takes exports again after startup completes.
#[tokio::test]
async fn an_unreadable_ingest_log_file_that_is_put_right_loses_no_export()
-> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let mut log = unreadable_log(0x5eed_3002).await?;
    let more = seeded_export(&mut log.rng, 1_800_000_000_000_000_000, 10);

    let (rt, loading) = start_runtime_with_unreadable_ingest_log(&log.state, &log.error()).await?;
    let query_error = run_query(&rt, SELECT_ALL)
        .await
        .expect_err("the query must refuse incomplete rows");
    assert!(query_error.to_string().contains(&log.query_error()));
    let refused = try_export(&rt, more.clone())
        .await
        .expect_err("the export must be refused while the log is unreadable");
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert_eq!(
        refused.message(),
        format!(
            "The OpenTelemetry logs export was not stored in dataset '{TABLE}'; retry the export. Cause: {}",
            log.query_error()
        )
    );
    let query_error = run_query(&rt, SELECT_ALL)
        .await
        .expect_err("the log still blocks a second query");
    assert!(query_error.to_string().contains(&log.query_error()));
    log.flip_changed_byte();
    tokio::time::timeout(Duration::from_mins(1), loading).await??;
    runtime_ready_check(&rt).await;
    assert_eq!(stored_rows(&rt).await?, log.rows(&[0, 1, 2, 3]));
    export(&rt, more.clone()).await?;
    let expected = sorted(
        log.rows(&[0, 1, 2, 3])
            .into_iter()
            .chain(expected_rows(&more))
            .collect(),
    );
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    drop(rt);

    let rt = start_runtime_with_ingest_log(&log.state).await;
    assert_eq!(stored_rows(&rt).await?, expected);
    rt.shutdown().await;
    Ok(())
}

/// How many logs under `state` there are, and how many of their heads list the feature
/// `ingest-log`, read from the files: what a build reads before it opens a dataset.
fn heads_listing_the_ingest_log(state: &Path) -> (usize, usize) {
    use prost::Message;
    let (mut heads, mut listing) = (0, 0);
    let mut pending = vec![state.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next)
            .expect("list a directory")
            .flatten()
        {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.file_name().is_some_and(|name| name == "head") {
                let bytes = std::fs::read(&path).expect("read a head");
                let head = object_store_occ::headlog::Head::decode(bytes.as_slice())
                    .expect("decode a head");
                heads += 1;
                if head
                    .features
                    .iter()
                    .any(|feature| feature == object_store_occ::headlog::INGEST_LOG)
                {
                    listing += 1;
                }
            }
        }
    }
    (heads, listing)
}

/// The head of a dataset's log lists the feature `ingest-log` from before the dataset's ingest
/// log acknowledges an export until a clean stop has committed that log. A build without the
/// ingest log refuses a head that lists it, so it opens the dataset only when the log holds no
/// export the dataset has not committed: after a clean stop, and not as a kill leaves it.
#[tokio::test]
async fn the_location_lists_the_ingest_log_until_a_clean_stop() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(Some("integration=debug,info"));
    let mut rng = StdRng::seed_from_u64(0x5eed_4001);
    let temp_dir = tempfile::tempdir()?;
    let state = temp_dir.path().join("state");
    register_test_connectors().await;

    let rt = start_runtime_with_ingest_log(&state).await;
    let first = seeded_export(&mut rng, 1_700_000_000_000_000_000, 20);
    export(&rt, first.clone()).await?;
    // The files as a kill would leave them now.
    let (heads, listing) = heads_listing_the_ingest_log(&state);
    assert!(heads >= 1, "the state holds a log's head");
    assert_eq!(
        listing, 1,
        "the dataset's head lists the log once it took an export"
    );
    assert_eq!(stored_rows(&rt).await?, sorted(expected_rows(&first)));
    rt.shutdown().await;
    drop(rt);
    assert_eq!(
        heads_listing_the_ingest_log(&state),
        (heads, 0),
        "a clean stop commits the log and stops listing it"
    );

    let rt = start_runtime_with_ingest_log(&state).await;
    assert_eq!(stored_rows(&rt).await?, sorted(expected_rows(&first)));
    let second = seeded_export(&mut rng, 1_800_000_000_000_000_000, 20);
    export(&rt, second.clone()).await?;
    assert_eq!(heads_listing_the_ingest_log(&state), (heads, 1));
    let both = sorted(
        expected_rows(&first)
            .into_iter()
            .chain(expected_rows(&second))
            .collect(),
    );
    assert_eq!(stored_rows(&rt).await?, both);
    rt.shutdown().await;
    drop(rt);
    assert_eq!(heads_listing_the_ingest_log(&state), (heads, 0));
    Ok(())
}
