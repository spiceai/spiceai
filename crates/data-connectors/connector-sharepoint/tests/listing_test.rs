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

//! The `sharepoint:` listing through SQL.

use std::sync::Arc;

use connector_sharepoint::sharepoint::{client::SharepointClient, table::SharepointTableProvider};
use datafusion::prelude::SessionContext;
use serde_json::json;

use crate::common::{FakeGraph, HANG_UP, item_id, query, run};

async fn listing(graph: FakeGraph, from: &str) -> SessionContext {
    let client = graph.start().await;
    let client = SharepointClient::new(client, from)
        .await
        .expect("the drive should resolve");
    let ctx = SessionContext::new();
    ctx.register_table(
        "docs",
        Arc::new(SharepointTableProvider::new(client, true, None)),
    )
    .expect("the table should register");
    ctx
}

#[test]
fn a_refused_download_is_an_error_not_content() {
    run(async {
        for status in [401, 403, 404, 429, 500, 503] {
            let graph = FakeGraph::with_files(&[("/a.md", "alpha"), ("/b.md", "beta")]).reply(
                &format!("/me/drive/items/{}/content", item_id("/b.md")),
                status,
                &json!({"error": {"code": "refusedCode", "message": "refused marker"}}),
            );
            let ctx = listing(graph, "sharepoint:me/root").await;

            // The listing itself still answers: no file is downloaded for it.
            assert_eq!(
                query(&ctx, "SELECT name FROM docs ORDER BY name").await,
                Ok("+------+\n| name |\n+------+\n| a.md |\n| b.md |\n+------+".to_string())
            );
            let error = query(&ctx, "SELECT name, content FROM docs ORDER BY name")
                .await
                .expect_err("a refused download should fail the query");
            for part in ["'b.md'", &status.to_string(), "refused marker"] {
                assert!(error.contains(part), "{status}: no {part} in: {error}");
            }
        }
    });
}

#[test]
fn reads_a_folder_whose_name_holds_url_and_html_characters() {
    run(async {
        for folder in ["R&D", "it's", "a#b", "50% off", "a+b", "a%20b", "é"] {
            let path = format!("/{folder}/x.md");
            let graph = FakeGraph::with_files(&[(path.as_str(), "alpha")]);
            let ctx = listing(graph, &format!("sharepoint:me/path:/{folder}")).await;
            assert_eq!(
                query(&ctx, "SELECT name, content FROM docs").await,
                Ok("+------+---------+\n| name | content |\n+------+---------+\n| x.md | alpha   |\n+------+---------+".to_string()),
                "folder {folder}"
            );
        }
    });
}

#[test]
fn a_folder_and_a_notebook_have_no_content() {
    run(async {
        let graph =
            FakeGraph::with_files(&[("/a.md", "alpha"), ("/dir/x.md", "beta"), ("/notebook", "")])
                .reply(
                    &format!("/me/drive/items/{}/content", item_id("/notebook")),
                    400,
                    &json!({"error": {"code": "invalidRequest", "message": "not a file"}}),
                );
        let ctx = listing(graph, "sharepoint:me/root").await;
        assert_eq!(
            query(&ctx, "SELECT name, content IS NULL AS missing FROM docs ORDER BY name").await,
            Ok("+----------+---------+\n| name     | missing |\n+----------+---------+\n| a.md     | false   |\n| dir      | true    |\n| notebook | true    |\n+----------+---------+".to_string())
        );
    });
}

#[test]
fn a_dropped_download_is_an_error() {
    run(async {
        let graph = FakeGraph::with_files(&[("/a.md", "alpha")]).reply(
            &format!("/me/drive/items/{}/content", item_id("/a.md")),
            HANG_UP,
            &json!(null),
        );
        let ctx = listing(graph, "sharepoint:me/root").await;
        let error = query(&ctx, "SELECT content FROM docs")
            .await
            .expect_err("a dropped connection should fail the query");
        assert!(
            error.contains(
                "the request to Microsoft Graph failed: connection closed before message completed"
            ),
            "{error}"
        );
    });
}
