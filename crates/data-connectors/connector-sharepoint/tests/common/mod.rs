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

//! A stand-in for Microsoft Graph that serves one drive from memory.
//!
//! It percent-decodes a request path once, as Graph does, so a path that the
//! connector encodes twice, or not at all, names no item here either.

use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use connector_sharepoint::sharepoint::GraphClient;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;
use graph_rs_sdk::GraphClientConfiguration;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use url::Url;

/// An answer that replaces the one the fake drive would give.
#[derive(Clone)]
pub struct Reply {
    /// [`HANG_UP`] closes the connection without an answer.
    pub status: u16,
    pub body: String,
}

pub const HANG_UP: u16 = 0;

#[derive(Default)]
pub struct FakeGraph {
    /// Files by their full path in the drive, such as `/reports/a.csv`.
    pub files: BTreeMap<String, String>,
    /// Replies by decoded request path and query, such as `/me/drive/items/x/content`.
    pub replies: BTreeMap<String, Reply>,
}

impl FakeGraph {
    pub fn with_files(files: &[(&str, &str)]) -> Self {
        Self {
            files: files
                .iter()
                .map(|(path, content)| ((*path).to_string(), (*content).to_string()))
                .collect(),
            ..Self::default()
        }
    }

    pub fn reply(mut self, path: &str, status: u16, body: &Value) -> Self {
        self.replies.insert(
            path.to_string(),
            Reply {
                status,
                body: body.to_string(),
            },
        );
        self
    }

    fn children(&self, folder: &str) -> Option<Value> {
        let prefix = format!("{}/", folder.trim_end_matches('/'));
        let mut children = BTreeMap::new();
        for (path, content) in &self.files {
            let Some(rest) = path.strip_prefix(&prefix) else {
                continue;
            };
            match rest.split_once('/') {
                None => children.insert(rest, item(path, Some(content))),
                Some((dir, _)) => children.insert(dir, item(&format!("{prefix}{dir}"), None)),
            };
        }
        (!children.is_empty()).then(|| json!({"value": children.into_values().collect::<Vec<_>>()}))
    }

    fn answer(&self, target: &str) -> Reply {
        let not_found = Reply {
            status: 404,
            body: json!({"error": {"code": "itemNotFound", "message": "The resource could not be found."}})
                .to_string(),
        };
        if let Some(reply) = self.replies.get(target) {
            return reply.clone();
        }
        let ok = |body: Value| Reply {
            status: 200,
            body: body.to_string(),
        };
        let path = target.split_once('?').map_or(target, |(path, _)| path);
        // `/me/drive/…` and `/drives/{id}/…` serve the same files.
        let Some(rest) = path
            .strip_prefix("/me/drive")
            .or_else(|| path.strip_prefix("/drives/drive-1"))
        else {
            return not_found;
        };
        if let Some(id) = rest
            .strip_prefix("/items/")
            .and_then(|r| r.strip_suffix("/content"))
        {
            return self
                .files
                .iter()
                .find(|(path, _)| item_id(path) == id)
                .map_or(not_found, |(_, content)| Reply {
                    status: 200,
                    body: content.clone(),
                });
        }
        let Some(rest) = rest.strip_prefix("/root") else {
            return not_found;
        };
        if rest == "/children" {
            return self.children("").map_or(not_found, ok);
        }
        if let Some(folder) = rest
            .strip_prefix(':')
            .and_then(|r| r.strip_suffix(":/children"))
        {
            return self.children(folder).map_or(not_found, ok);
        }
        if let Some(content) = rest
            .strip_prefix(':')
            .and_then(|r| r.strip_suffix(":/content"))
            .and_then(|file| self.files.get(file))
        {
            return Reply {
                status: 200,
                body: content.clone(),
            };
        }
        let Some(item_path) = rest.strip_prefix(':').and_then(|r| r.strip_suffix(':')) else {
            return not_found;
        };
        match self.files.get(item_path) {
            Some(content) => ok(item(item_path, Some(content))),
            None if self.children(item_path).is_some() => ok(item(item_path, None)),
            None => not_found,
        }
    }

    /// Starts the server and returns a client whose requests go to it.
    pub async fn start(self) -> Arc<GraphClient> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the fake Graph server should bind");
        let addr = listener
            .local_addr()
            .expect("the fake Graph server should have an address");
        let server = Arc::new(self);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let graph = Arc::clone(&server);
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => head.extend_from_slice(&buf[..n]),
                        }
                    }
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let raw = head.split_whitespace().nth(1).unwrap_or_default();
                    let target = percent_encoding::percent_decode_str(raw)
                        .decode_utf8_lossy()
                        .trim_start_matches("/v1.0")
                        .replace("{host}", &addr.to_string());
                    let Reply { status, body } = graph.answer(&target);
                    if status == HANG_UP {
                        return;
                    }
                    let body = body.replace("{host}", &addr.to_string());
                    let response = format!(
                        "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let mut client = GraphClient::from(
            GraphClientConfiguration::new()
                .access_token("unused-test-token")
                .https_only(false),
        );
        client.use_test_endpoint(
            &Url::parse(&format!("http://{addr}/v1.0")).expect("the endpoint should parse"),
        );
        Arc::new(client)
    }
}

/// How Graph describes the file with `content` at `path`, or the folder there.
pub fn item(path: &str, content: Option<&str>) -> Value {
    let name = path.rsplit('/').next().unwrap_or_default();
    let mut item = json!({
        "createdBy": {}, "createdDateTime": "2026-01-02T03:04:05Z",
        "eTag": format!("e-{name}"), "cTag": format!("c-{name}"),
        "id": item_id(path), "lastModifiedBy": {},
        "lastModifiedDateTime": "2026-01-02T03:04:05Z", "name": name,
        "size": content.map_or(0, str::len),
        "webUrl": "https://example.sharepoint.com/item",
    });
    if name.ends_with(".one") {
        // How Graph describes a OneNote notebook: neither a file nor a folder.
        item["package"] = json!({"type": "oneNote"});
    } else if content.is_none() {
        item["folder"] = json!({"childCount": 1});
    }
    item
}

/// The id the fake drive gives the item at `path`.
pub fn item_id(path: &str) -> String {
    path.bytes().map(|b| format!("{b:02x}")).collect()
}

/// Runs `sql` and formats its rows, or returns the error's text.
pub async fn query(ctx: &SessionContext, sql: &str) -> Result<String, String> {
    let batches = async { ctx.sql(sql).await?.collect().await }
        .await
        .map_err(|e| e.to_string())?;
    pretty_format_batches(&batches)
        .map(|table| table.to_string())
        .map_err(|e| e.to_string())
}

/// Runs a test on threads with large stacks: the SDK's futures overflow the
/// default ones in a debug build.
pub fn run<F>(test: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    const STACK: usize = 64 * 1024 * 1024;
    let thread = std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(STACK)
                .enable_all()
                .build()
                .expect("the test runtime should build")
                .block_on(async {
                    tokio::time::timeout(Duration::from_mins(1), test)
                        .await
                        .expect("the test should finish within a minute");
                });
        })
        .expect("the test thread should start");
    if let Err(panic) = thread.join() {
        std::panic::resume_unwind(panic);
    }
}
