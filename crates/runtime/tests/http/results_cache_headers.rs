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

//! The results-cache headers on a `/v1/sql` response. A result served stale
//! keeps `max-age` at `item_ttl` beside its `Age`, as a fresh one does, so a
//! recipient reads it as `Age - max-age` seconds stale, inside
//! `stale-while-revalidate` (RFC 9111 §4.2, RFC 5861 §3). `max-age=0` would
//! read as `Age` seconds stale.

use std::sync::Arc;
use std::time::{Duration, Instant};

use app::AppBuilder;
use reqwest::Client;
use runtime::Runtime;
use serde_json::{Value, json};
use spicepod::component::{
    caching::{Caching, SQLResultsCacheConfig},
    runtime::Runtime as SpicepodRuntime,
    view::View,
};

use super::start_runtime_http_server;
use crate::utils::{register_test_connectors, runtime_ready_check, test_request_context};
use crate::{configure_test_datafusion, init_tracing};

const SQL: &str = "SELECT val FROM swr_values WHERE id = 3";
/// `item_ttl`, long enough that an entry refreshed on a slow runner is still
/// fresh when the next poll reads it.
const ITEM_TTL_SECS: u64 = 2;
const CACHE_CONTROL: &str = "max-age=2, stale-while-revalidate=300";

/// The results-cache headers and the rows of one `/v1/sql` response.
#[derive(Debug)]
struct CachedResponse {
    status: Option<String>,
    x_cache: Option<String>,
    cache_control: Option<String>,
    age: Option<u64>,
    rows: Value,
}

async fn post_sql(client: &Client, base_url: &str) -> Result<CachedResponse, String> {
    let response = client
        .post(format!("{base_url}/v1/sql"))
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::CONTENT_TYPE, "text/plain")
        .body(SQL)
        .send()
        .await
        .map_err(|e| format!("Failed to call /v1/sql: {e}"))?;

    let code = response.status();
    if !code.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(format!("/v1/sql returned {code}: {body}"));
    }

    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .map(|value| {
                value
                    .to_str()
                    .map(ToString::to_string)
                    .map_err(|e| format!("`{name}` is not visible ASCII: {e}"))
            })
            .transpose()
    };
    let status = header("results-cache-status")?;
    let x_cache = header("x-cache")?;
    let cache_control = header("cache-control")?;
    let age = header("age")?
        .map(|age| {
            age.parse::<u64>()
                .map_err(|e| format!("`age` `{age}` is not a whole number of seconds: {e}"))
        })
        .transpose()?;

    let rows = response
        .json::<Value>()
        .await
        .map_err(|e| format!("Failed to read the /v1/sql response as JSON: {e}"))?;

    Ok(CachedResponse {
        status,
        x_cache,
        cache_control,
        age,
        rows,
    })
}

#[tokio::test]
async fn a_stale_v1_sql_result_keeps_max_age_at_item_ttl() -> Result<(), String> {
    let _tracing = init_tracing(Some("integration=debug,info"));

    test_request_context()
        .scope(async {
            register_test_connectors().await;
            configure_test_datafusion();

            let mut view = View::new("swr_values".to_string());
            view.sql = Some(
                "SELECT * FROM (VALUES (1, 100), (2, 120), (3, 155)) AS t(id, val)".to_string(),
            );
            let app = AppBuilder::new("results_cache_headers_test")
                .with_view(view)
                .with_runtime(SpicepodRuntime {
                    caching: Caching {
                        sql_results: Some(SQLResultsCacheConfig {
                            enabled: true,
                            item_ttl: Some(format!("{ITEM_TTL_SECS}s")),
                            stale_while_revalidate_ttl: Some("5m".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .build();
            let rt = Arc::new(Runtime::builder().with_app(app).build().await);
            Arc::clone(&rt).load_components().await;
            runtime_ready_check(&rt).await;
            let base_url = start_runtime_http_server(Arc::clone(&rt)).await?;

            // A request that hangs fails the test rather than outliving the
            // polling deadline below.
            let client = Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|e| format!("Failed to build the HTTP client: {e}"))?;
            let rows = json!([{ "val": 155 }]);

            let produced_at = Instant::now();
            let miss = post_sql(&client, &base_url).await?;
            assert_eq!(miss.rows, rows);
            assert_eq!(miss.status.as_deref(), Some("MISS"));
            assert_eq!(miss.x_cache.as_deref(), Some("Miss from spiceai"));
            assert_eq!(miss.cache_control.as_deref(), Some(CACHE_CONTROL));
            assert_eq!(
                miss.age, None,
                "a result the query just produced has no `Age`"
            );

            // Age the entry past `item_ttl` into the stale-while-revalidate
            // window. The sleep is the behavior under test (TTL expiry).
            tokio::time::sleep(Duration::from_millis(ITEM_TTL_SECS * 1_000 + 200)).await;

            let stale = post_sql(&client, &base_url).await?;
            let since_produced = produced_at.elapsed().as_secs();
            assert_eq!(stale.rows, rows);
            assert_eq!(stale.status.as_deref(), Some("STALE"));
            assert_eq!(stale.x_cache.as_deref(), Some("Hit from spiceai"));
            assert_eq!(stale.cache_control.as_deref(), Some(CACHE_CONTROL));
            let age = stale.age.expect("a stale result has an `Age`");
            assert!(
                (ITEM_TTL_SECS..=since_produced).contains(&age),
                "a stale result is past `item_ttl` and no older than the {since_produced}s \
                 since it was produced: age {age}"
            );

            // The stale read refreshes the entry in the background; once the
            // new result is stored, the same query is a fresh hit. Every
            // response until then is the cached result, served stale.
            let hit = tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let response = post_sql(&client, &base_url).await?;
                    assert_eq!(response.rows, rows, "{response:?}");
                    assert_eq!(
                        response.x_cache.as_deref(),
                        Some("Hit from spiceai"),
                        "{response:?}"
                    );
                    assert_eq!(
                        response.cache_control.as_deref(),
                        Some(CACHE_CONTROL),
                        "{response:?}"
                    );
                    match response.status.as_deref() {
                        Some("HIT") => return Ok::<_, String>(response),
                        Some("STALE") => {
                            let age = response.age.expect("a stale result has an `Age`");
                            assert!(
                                age >= ITEM_TTL_SECS,
                                "a stale result is past `item_ttl`: {response:?}"
                            );
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        _ => panic!(
                            "only the cached result is served while it refreshes: {response:?}"
                        ),
                    }
                }
            })
            .await
            .map_err(|_| "the stale entry was not refreshed within 20s".to_string())??;
            let age = hit.age.expect("a cached result has an `Age`");
            assert!(
                age <= ITEM_TTL_SECS,
                "a fresh hit is no older than `item_ttl`: age {age}"
            );

            Ok(())
        })
        .await
}
