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

//! A `sharepoint:` dataset that names its drive, group or site.

use connector_sharepoint::sharepoint::client::SharepointClient;
use serde_json::{Value, json};

use crate::common::{FakeGraph, run};

const COLLECTIONS: &[(&str, &str, &str)] = &[
    ("drive", "/drives", "name"),
    ("group", "/groups", "displayName"),
    ("site", "/sites", "name"),
];

/// Serves `pages` as the collection at `path`, linked by `@odata.nextLink`.
fn collection(path: &str, key: &str, pages: &[Value]) -> FakeGraph {
    let mut graph = FakeGraph::default();
    for (i, page) in pages.iter().enumerate() {
        let mut body = json!({"value": page});
        if i + 1 < pages.len() {
            body["@odata.nextLink"] = json!(format!("http://{{host}}/v1.0{path}?page={}", i + 1));
        }
        let target = if i == 0 {
            format!("{path}?$select=id,{key}")
        } else {
            format!("{path}?page={i}")
        };
        graph = graph.reply(&target, 200, &body);
    }
    for id in ["id-1", "id-2"] {
        graph = graph.reply(
            &format!("{path}/{id}/drive"),
            200,
            &json!({"id": "drive-1"}),
        );
    }
    graph
}

async fn resolve(graph: FakeGraph, from: &str) -> Result<String, String> {
    let client = graph.start().await;
    SharepointClient::new(client, from)
        .await
        .map(|client| format!("{client:?}"))
        .map_err(|e| e.to_string())
}

#[test]
fn finds_a_name_on_a_later_page() {
    run(async {
        for (kind, path, key) in COLLECTIONS {
            let graph = collection(
                path,
                key,
                &[
                    json!([{"id": "id-1", *key: "First"}]),
                    json!([{"id": "id-2", *key: "Second"}]),
                ],
            );
            let resolved = resolve(graph, &format!("sharepoint:{kind}:Second/root")).await;
            assert!(
                resolved
                    .as_ref()
                    .is_ok_and(|client| client.contains("id-2")),
                "{kind}: {resolved:?}"
            );
        }
    });
}

#[test]
fn refuses_a_name_that_several_share() {
    run(async {
        for (kind, path, key) in COLLECTIONS {
            let graph = collection(
                path,
                key,
                &[json!([{"id": "id-1", *key: "Same"}, {"id": "id-2", *key: "Same"}])],
            );
            let error = resolve(graph, &format!("sharepoint:{kind}:Same/root"))
                .await
                .expect_err("an ambiguous name should be refused");
            for part in ["Same", "id-1", "id-2", &format!("{kind}Id:")] {
                assert!(error.contains(part), "{kind}: no {part} in: {error}");
            }
        }
    });
}

#[test]
fn reports_why_the_names_could_not_be_listed() {
    run(async {
        for (kind, path, key) in COLLECTIONS {
            let graph = FakeGraph::default().reply(
                &format!("{path}?$select=id,{key}"),
                403,
                &json!({"error": {"code": "accessDenied", "message": "refused marker"}}),
            );
            let error = resolve(graph, &format!("sharepoint:{kind}:Any/root"))
                .await
                .expect_err("a refused listing should be an error");
            assert!(error.contains("refused marker"), "{kind}: {error}");
        }
    });
}
