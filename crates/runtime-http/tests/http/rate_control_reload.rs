/*
Copyright 2026 The Spice.ai OSS Authors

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

//! A dataset removed from the app releases its HTTP origin, so a dataset added
//! in its place in the same reload may set other rate-control settings there.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use app::{App, AppBuilder};
use axum::{Router, routing::get};
use futures::TryStreamExt;
use runtime::Runtime;
use spicepod::{component::dataset::Dataset, param::Params as DatasetParams};
use tokio::net::TcpListener;

use super::load_runtime;
use crate::init_tracing;
use crate::utils::{register_test_connectors, test_request_context, wait_until_true};

fn spicepod_app(addr: SocketAddr, name: &str, requests_per_second_limit: u32) -> App {
    let mut dataset = Dataset::new(format!("http://{addr}/v1"), name);
    dataset.params = Some(DatasetParams::from_string_map(HashMap::from([
        ("file_format".to_string(), "json".to_string()),
        ("allowed_request_paths".to_string(), "/items".to_string()),
        (
            "requests_per_second_limit".to_string(),
            requests_per_second_limit.to_string(),
        ),
    ])));
    AppBuilder::new("http_rate_control_reload")
        .with_dataset(dataset)
        .build()
}

async fn answers(rt: &Runtime, dataset: &str) -> bool {
    let sql = format!("SELECT content FROM {dataset} WHERE request_path = '/items'");
    let Ok(response) = rt.datafusion().query_builder(&sql).build().run().await else {
        return false;
    };
    response
        .data
        .try_collect::<Vec<_>>()
        .await
        .is_ok_and(|batches| batches.iter().any(|batch| batch.num_rows() > 0))
}

#[tokio::test]
async fn a_dataset_renamed_with_another_rate_limit_loads() -> Result<(), String> {
    let _tracing = init_tracing(None);
    register_test_connectors().await;

    test_request_context()
        .scope(async {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| e.to_string())?;
            let addr = listener.local_addr().map_err(|e| e.to_string())?;
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let server = Router::new().route(
                "/v1/items",
                get(|| async { ([("content-type", "application/json")], r#"[{"id":1}]"#) }),
            );
            tokio::spawn(async move {
                axum::serve(listener, server)
                    .with_graceful_shutdown(async {
                        rx.await.ok();
                    })
                    .await
                    .unwrap_or_default();
            });

            let rt = Arc::new(load_runtime(spicepod_app(addr, "items", 10)).await?);
            assert!(answers(&rt, "items").await, "items should load");

            Arc::clone(&rt)
                .apply_app(Arc::new(spicepod_app(addr, "items_v2", 20)))
                .await;

            assert!(
                wait_until_true(Duration::from_secs(30), || answers(&rt, "items_v2")).await,
                "items_v2 should load with its own requests_per_second_limit"
            );
            tx.send(())
                .map_err(|()| "Failed to send shutdown signal".to_string())?;
            Ok(())
        })
        .await
}
