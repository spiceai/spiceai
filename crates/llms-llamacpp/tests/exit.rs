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

//! A process exits while a request still holds its model.

use std::time::Duration;

use futures::StreamExt;
use llms::chat::Chat;
use serde_json::json;
use tokio::process::Command;

use crate::content_parts::load;
use crate::{qwen3_gguf, request};

/// Set in the process that this test starts and watches exit.
const CHILD: &str = "SPICE_TEST_EXITS_WITH_A_MODEL";

/// How long that process may take: it loads the model and stops, which takes seconds, or more
/// where the model is still to be downloaded.
const EXITS_WITHIN: Duration = Duration::from_secs(600);

/// On Apple GPUs ggml aborts a process that exits with a model's memory allocated. The test
/// runs itself in a second process, because no model loads after `unload_all`.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_exits_cleanly_while_a_request_holds_its_model() {
    if std::env::var_os(CHILD).is_none() {
        let test = "exit::a_process_exits_cleanly_while_a_request_holds_its_model";
        let child = Command::new(std::env::current_exe().expect("this test's binary"))
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, "1")
            .kill_on_drop(true)
            .output();
        let child = tokio::time::timeout(EXITS_WITHIN, child)
            .await
            .expect("the second process exits")
            .expect("the second process starts");
        let (out, err) = (
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        assert!(child.status.success(), "{}\n{out}\n{err}", child.status);
        assert!(out.contains("1 passed"), "the test ran: {out}");
        return;
    }
    let model = load(&qwen3_gguf().await, "qwen3").await;
    let mut reply = model
        .chat_stream(request(json!({
            "model": "qwen3",
            "messages": [{ "role": "user", "content": "Count from 1 to 10000, one number a line." }],
            "reasoning_effort": "none",
            "temperature": 0,
            "stream": true,
        })))
        .await
        .expect("a reply");
    reply
        .next()
        .await
        .expect("a chunk")
        .expect("the reply starts");

    llms_llamacpp::unload_all();
    let mut last = None;
    while let Some(chunk) = reply.next().await {
        last = Some(chunk);
    }
    let ended = last.expect("the reply ends").expect_err("it was cut short");
    assert!(ended.to_string().contains("stopped"), "{ended}");
    // As a cache that outlives the runtime does.
    std::mem::forget((model, reply));
}
