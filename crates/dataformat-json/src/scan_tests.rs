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

use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

use crate::{Format, SpiceJsonFormat};

#[derive(Clone, Copy, Debug)]
enum Payload {
    File,
    Stream,
}

/// Registers `body` as the table `records` in `ctx`, read by `format` from a local file
/// or a remote store. The returned directory holds the local file.
async fn register(
    ctx: &SessionContext,
    body: &[u8],
    format: SpiceJsonFormat,
    payload: Payload,
) -> datafusion::error::Result<tempfile::TempDir> {
    let directory = tempfile::tempdir().expect("create JSON fixture directory");
    let location = match payload {
        Payload::File => {
            let path = directory.path().join("records.json");
            std::fs::write(&path, body).expect("write JSON fixture");
            ListingTableUrl::parse(path.to_str().expect("UTF-8 fixture path"))?
        }
        Payload::Stream => {
            let store = Arc::new(InMemory::new());
            store
                .put(&Path::from("records.json"), body.to_vec().into())
                .await?;
            let url = ObjectStoreUrl::parse("memory://json-audit")?;
            ctx.runtime_env().register_object_store(url.as_ref(), store);
            ListingTableUrl::parse("memory://json-audit/records.json")?
        }
    };
    // A registered schema can outlive the file from which it was inferred.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let options = ListingOptions::new(Arc::new(format)).with_file_extension(".json");
    let config = ListingTableConfig::new(location)
        .with_listing_options(options)
        .with_schema(schema);
    ctx.register_table("records", Arc::new(ListingTable::try_new(config)?))?;
    Ok(directory)
}

async fn scan(
    body: &[u8],
    format: Format,
    payload: Payload,
) -> datafusion::error::Result<Vec<i64>> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(2));
    let _directory = register(
        &ctx,
        body,
        SpiceJsonFormat::default().with_format(format),
        payload,
    )
    .await?;
    let batches = ctx
        .sql("SELECT id FROM records ORDER BY id")
        .await?
        .collect()
        .await?;
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        assert_eq!(ids.null_count(), 0, "fixture IDs are not null");
        rows.extend(ids.values().iter().copied());
    }
    Ok(rows)
}

const MIB: usize = 1024 * 1024;

/// A session whose query memory pool holds `bytes`, reading 64 records a batch.
fn session_with_memory(bytes: usize) -> SessionContext {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(bytes, 1.0)
        .build_arc()
        .expect("runtime with a memory limit");
    SessionContext::new_with_config_rt(SessionConfig::new().with_batch_size(64), runtime)
}

/// The count of `records` and the sum of their IDs, read by `format` in `ctx`.
async fn count_in(
    ctx: &SessionContext,
    body: &[u8],
    format: SpiceJsonFormat,
    payload: Payload,
) -> datafusion::error::Result<(i64, i64)> {
    let _directory = register(ctx, body, format, payload).await?;
    let batches = ctx
        .sql("SELECT count(*), sum(id) FROM records")
        .await?
        .collect()
        .await?;
    let column = |index: usize| {
        batches[0]
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count and sum are Int64")
            .value(0)
    };
    Ok((column(0), column(1)))
}

/// Newline-delimited records several times larger in total than the query memory pool
/// stream from a local file a batch at a time, including in an `auto`-format file, which
/// is read whole only when it is a SODA response.
#[tokio::test]
async fn records_larger_than_the_pool_stream_from_a_local_file() {
    let pad = "x".repeat(1100);
    let body = (0..4096).fold(String::new(), |mut body, i| {
        writeln!(body, "{{\"id\":{i},\"pad\":\"{pad}\"}}").expect("write to a String");
        body
    });
    assert!(body.len() > 4 * MIB, "{} bytes", body.len());
    let expected_sum: i64 = (0..4096).sum();
    for format in [Format::Auto, Format::Json, Format::Jsonl] {
        let ctx = session_with_memory(MIB);
        let counted = count_in(
            &ctx,
            body.as_bytes(),
            SpiceJsonFormat::default().with_format(format),
            Payload::File,
        )
        .await
        .expect("records stream under the pool");
        assert_eq!(counted, (4096, expected_sum), "{format:?}");
    }
}

/// One record larger than the query memory pool fails the query, naming the file and
/// the fix, instead of being held whole outside the pool.
#[tokio::test]
async fn a_record_larger_than_the_pool_is_refused() {
    let body = format!(
        "{{\"id\":1,\"pad\":\"{}\"}}\n{{\"id\":2}}\n",
        "x".repeat(4 * MIB)
    );
    for format in [Format::Jsonl, Format::Object, Format::Auto, Format::Json] {
        let ctx = session_with_memory(MIB);
        let error = count_in(
            &ctx,
            body.as_bytes(),
            SpiceJsonFormat::default().with_format(format),
            Payload::File,
        )
        .await
        .expect_err("a record larger than the pool is refused");
        let message = error.to_string();
        assert!(
            message.contains(
                "records.json': holding the decoded data would pass the query memory limit. \
                 Raise `runtime.query.memory_limit`, or split the file into smaller files."
            ),
            "{format:?}: {message}"
        );
    }
}

/// A SODA response in a local `auto`-format file is still read as SODA after its first
/// value decides it, with or without a byte order mark.
#[tokio::test]
async fn soda_response_in_an_auto_file_is_read_as_soda() {
    let response = br#"{"meta":{"view":{"columns":[{"fieldName":"id","dataTypeName":"number"}]}},"data":[[3],[1],[2]]}"#;
    let mut with_bom = vec![0xEF, 0xBB, 0xBF];
    with_bom.extend_from_slice(response);
    for (body, payload) in [
        (&response[..], Payload::File),
        (&response[..], Payload::Stream),
        (&with_bom[..], Payload::File),
    ] {
        let rows = scan(body, Format::Auto, payload)
            .await
            .expect("a SODA response is read");
        assert_eq!(rows, vec![1, 2, 3], "{payload:?}");
    }
}

/// A dense document read through `json_pointer` reads every row under a pool a few
/// times the document's size, which holds the document and the extracted value.
#[tokio::test]
async fn dense_json_pointer_document_reads_under_a_pool_twice_its_size() {
    let rows: Vec<String> = (0..50_000).map(|i| format!(r#"{{"id":{i}}}"#)).collect();
    let body = format!(r#"{{"rows":[{}],"n":50000}}"#, rows.join(","));
    let expected_sum: i64 = (0..50_000).sum();
    let ctx = session_with_memory(4 * body.len());
    let counted = count_in(
        &ctx,
        body.as_bytes(),
        SpiceJsonFormat::default()
            .with_format(Format::Json)
            .with_json_pointer("/rows".to_string()),
        Payload::File,
    )
    .await
    .expect("the document and its rows fit the pool");
    assert_eq!(counted, (50_000, expected_sum));
}

#[tokio::test]
async fn array_scan_preserves_complete_input() {
    for body in [
        &b"[]"[..],
        &br#"[{"id":1},{"id":2},{"id":3},{"id":4},{"id":5}]"#[..],
    ] {
        let oracle: Vec<serde_json::Value> = serde_json::from_slice(body).expect("valid array");
        let expected: Vec<i64> = oracle
            .iter()
            .map(|row| row["id"].as_i64().expect("integer ID"))
            .collect();
        for format in [Format::Array, Format::Auto, Format::Json] {
            for payload in [Payload::File, Payload::Stream] {
                let rows = scan(body, format, payload)
                    .await
                    .expect("scan complete array");
                assert_eq!(rows, expected, "{format:?}/{payload:?}");
            }
        }
    }
}

#[tokio::test]
async fn array_scan_rejects_eof_after_separator() {
    let mut accepted = Vec::new();
    for body in [
        &b"["[..],
        &b"[ \n\t"[..],
        &br#"[{"id":1},"#[..],
        &b"[{\"id\":1}, \n\t"[..],
        &br#"[{"id":1},{"id":2},{"id":3},"#[..],
    ] {
        let oracle = serde_json::from_slice::<Vec<serde_json::Value>>(body)
            .expect_err("the independent parser must reject the truncated fixture");
        assert_eq!(oracle.classify(), serde_json::error::Category::Eof);
        for format in [Format::Array, Format::Auto, Format::Json] {
            for payload in [Payload::File, Payload::Stream] {
                match scan(body, format, payload).await {
                    Ok(rows) => accepted.push(format!(
                        "{format:?}/{payload:?}: {:?} returned {rows:?}",
                        String::from_utf8_lossy(body)
                    )),
                    Err(error) => assert!(
                        error.to_string().contains("closing ']'"),
                        "expected the end-of-array error, got {error} for {format:?}/{payload:?}"
                    ),
                }
            }
        }
    }
    assert_eq!(
        accepted,
        Vec::<String>::new(),
        "truncated arrays must fail, not return a successful prefix"
    );
}
