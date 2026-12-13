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

//! Over Flight SQL, the schema `GetFlightInfo` advertises for a query that projects
//! `vector_search`'s `_score` must equal the schema of the stream `DoGet` sends. ADBC and
//! arrow-go compare the two and reject the result ("endpoint 0 returned inconsistent schema")
//! when `_score`'s nullability differs, for prepared statements with bound parameters and for
//! plain statements alike.
//!
//! Embeddings come from a local OpenAI-compatible stub, so the test needs no credentials.

use std::{collections::HashMap, fmt::Write as _, net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Context as _;
use app::AppBuilder;
use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_flight::{FlightInfo, sql::client::FlightSqlServiceClient};
use arrow_schema::{Field, Schema};
use axum::{Json, Router, routing::post};
use futures::TryStreamExt as _;
use runtime::{Runtime, auth::EndpointAuth};
use serde_json::{Value, json};
use spicepod::component::dataset::Dataset;
use spicepod::component::embeddings::Embeddings;
use spicepod::param::Params;
use spicepod::semantic::{Column, ColumnLevelEmbeddingConfig};
use tonic::transport::Channel;

use super::create_api_bindings_config;
use crate::utils::{register_test_connectors, runtime_ready_check, test_request_context};
use crate::{configure_test_datafusion, init_tracing};

const MODEL: &str = "stub";

/// The stub's embedding of `text`: one dimension per keyword, plus a small constant.
fn stub_embedding(text: &str) -> Vec<f32> {
    let has = |needle: &str| {
        if text.contains(needle) { 1.0 } else { 0.0 }
    };
    vec![has("angry"), has("customer"), has("complaint"), 0.1]
}

async fn embeddings_handler(Json(body): Json<Value>) -> Json<Value> {
    let inputs: Vec<String> = match &body["input"] {
        Value::String(s) => vec![s.clone()],
        Value::Array(items) => items
            .iter()
            .map(|v| v.as_str().unwrap_or_default().to_string())
            .collect(),
        _ => Vec::new(),
    };
    let data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(i, t)| json!({"object": "embedding", "index": i, "embedding": stub_embedding(t)}))
        .collect();
    Json(json!({
        "object": "list",
        "model": body["model"],
        "data": data,
        "usage": {"prompt_tokens": 1, "total_tokens": 1}
    }))
}

async fn start_stub() -> Result<SocketAddr, anyhow::Error> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let router = Router::new().route("/v1/embeddings", post(embeddings_handler));
    tokio::spawn(async move { axum::serve(listener, router).await });
    Ok(addr)
}

const ROWS: &[(i64, i64, &str)] = &[
    (1, 7, "angry customer complaints about delays"),
    (2, 7, "a customer praised the service"),
    (3, 3, "complaint about billing"),
    (4, 7, "quiet week with no tickets"),
    (5, 3, "angry reply to a complaint"),
];

fn dataset(dir: &std::path::Path) -> Result<Dataset, anyhow::Error> {
    let mut csv = String::from("id,nation,comment\n");
    for (id, nation, comment) in ROWS {
        writeln!(csv, "{id},{nation},{comment}")?;
    }
    std::fs::write(dir.join("docs.csv"), csv)?;

    let mut ds = Dataset::new(format!("file:{}/", dir.display()), "docs");
    ds.params = Some(Params::from_string_map(HashMap::from([(
        "file_format".to_string(),
        "csv".to_string(),
    )])));
    ds.columns = vec![Column {
        name: "comment".to_string(),
        embeddings: vec![ColumnLevelEmbeddingConfig {
            model: MODEL.to_string(),
            row_ids: Some(vec!["id".to_string()]),
            chunking: None,
            vector_size: None,
            engine: None,
            params: None,
            aggregation: None,
            max_elements_per_row: None,
        }],
        description: None,
        full_text_search: None,
        r#type: None,
        nullable: None,
        metadata: HashMap::new(),
    }];
    Ok(ds)
}

/// Starts a runtime over [`ROWS`], embedded by the local stub, with its Flight server up, and
/// returns a channel to that server.
async fn start_runtime(dir: &std::path::Path) -> Result<(Arc<Runtime>, Channel), anyhow::Error> {
    let stub = start_stub().await?;
    let mut embedding = Embeddings::new(format!("openai:{MODEL}"), MODEL);
    embedding.params = HashMap::from([
        ("endpoint".to_string(), format!("http://{stub}/v1").into()),
        (
            "openai_api_key".to_string(),
            "sk-not-a-real-key".to_string().into(),
        ),
    ]);
    let app = AppBuilder::new("vector_search_flight_schema")
        .with_embedding(embedding)
        .with_dataset(dataset(dir)?)
        .build();

    register_test_connectors().await;
    configure_test_datafusion();
    let api_config = create_api_bindings_config();
    let flight_url = format!("http://{}", api_config.flight_bind_address);
    let rt = Arc::new(
        Runtime::builder()
            .with_http_api(std::sync::Arc::new(runtime_http::SpiceHttpApi))
            .with_app(app)
            .build()
            .await,
    );

    let servers = Arc::clone(&rt);
    tokio::spawn(async move {
        Box::pin(servers.start_servers(api_config, None, EndpointAuth::no_auth())).await
    });
    tokio::select! {
        () = tokio::time::sleep(Duration::from_mins(2)) => {
            anyhow::bail!("Timed out waiting for components to load");
        }
        () = Arc::clone(&rt).load_components() => {}
    }
    runtime_ready_check(&rt).await;

    let started = std::time::Instant::now();
    let channel = loop {
        match Channel::from_shared(flight_url.clone())?.connect().await {
            Ok(channel) => break channel,
            Err(e) if started.elapsed() > Duration::from_secs(30) => {
                return Err(anyhow::Error::from(e).context("Flight server not ready"));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };
    Ok((rt, channel))
}

/// Reads the stream behind `info` and asserts that its schema equals the advertised one,
/// field by field, nullability included. Returns the number of rows streamed.
async fn assert_stream_matches_advertised(
    client: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
    case: &str,
) -> Result<usize, anyhow::Error> {
    let advertised = info.clone().try_decode_schema()?;
    let ticket = info
        .endpoint
        .first()
        .and_then(|e| e.ticket.clone())
        .with_context(|| format!("no ticket for {case}"))?;
    let batches: Vec<RecordBatch> = client.do_get(ticket).await?.try_collect().await?;
    let streamed = batches
        .first()
        .with_context(|| format!("no batch for {case}"))?
        .schema();
    let fields = |s: &Schema| {
        s.fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        fields(&advertised),
        fields(streamed.as_ref()),
        "{case}: the GetFlightInfo schema must equal the DoGet stream schema"
    );
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

fn param_batch(column: ArrayRef) -> Result<RecordBatch, anyhow::Error> {
    let schema = Schema::new(vec![Field::new("$1", column.data_type().clone(), true)]);
    Ok(RecordBatch::try_new(Arc::new(schema), vec![column])?)
}

#[tokio::test(flavor = "multi_thread")]
async fn vector_search_score_flight_info_schema_matches_stream() -> Result<(), anyhow::Error> {
    let _tracing = init_tracing(None);
    test_request_context()
        .scope(async {
            let dir = tempfile::tempdir()?;
            let (_rt, channel) = start_runtime(dir.path()).await?;
            let mut client = FlightSqlServiceClient::new(channel);

            // Prepared statements with a bound parameter: in the search text, and only in
            // `WHERE` with the search text a literal.
            let prepared: [(&str, ArrayRef); 2] = [
                (
                    "SELECT id, _score FROM vector_search(docs, $1, 3)",
                    Arc::new(StringArray::from(vec!["angry customer complaints"])),
                ),
                (
                    "SELECT id, _score FROM vector_search(docs, 'angry customer complaints', 3) \
                     WHERE nation = $1",
                    Arc::new(Int64Array::from(vec![7])),
                ),
            ];
            for (sql, param) in prepared {
                let mut stmt = client.prepare(sql.to_string(), None).await?;
                stmt.set_parameters(param_batch(param)?)?;
                let info = stmt.execute().await?;
                let rows = assert_stream_matches_advertised(&mut client, info, sql).await?;
                assert_eq!(rows, 3, "{sql}: vector_search(..., 3) returns 3 rows");
            }

            // A plain statement with no parameters takes the same schemas.
            let sql = "SELECT id, _score FROM vector_search(docs, 'angry customer complaints', 3)";
            let info = client.execute(sql.to_string(), None).await?;
            let rows = assert_stream_matches_advertised(&mut client, info, sql).await?;
            assert_eq!(rows, 3, "{sql}: vector_search(..., 3) returns 3 rows");

            Ok(())
        })
        .await
}
