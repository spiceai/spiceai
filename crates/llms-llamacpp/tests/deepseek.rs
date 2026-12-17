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

//! `DeepSeek-V4.1-Flash-1214`'s prompts, against the encoder `DeepSeek` publishes with the model.
//!
//! The expected prompts in `prompts.json`, and the replies in `replies.json` that the crate's
//! unit tests read back, are what `encoding/encoding.py` of `deepseek-ai/DeepSeek-V4.1-Flash-1214`
//! at `1589ebaad349c28fa53ee02584ff0b48c1728522` gives. `DeepSeek` calls that file authoritative
//! over the model's chat template. Never regenerate them from what Spice renders.

use serde_json::{Value, json};

use crate::content_parts::with_template;
use crate::request;

/// `DeepSeek`'s own template, and unsloth's port of it, which their GGUFs of the model carry.
const TEMPLATES: [(&str, &str); 2] = [
    (
        "deepseek-ai",
        include_str!("testdata/deepseek-v4.1-flash-1214/chat_template.jinja"),
    ),
    (
        "unsloth",
        include_str!("testdata/deepseek-v4.1-flash-1214/chat_template.unsloth.jinja"),
    ),
];

/// Requests, each with the prompt `encoding.py` gives it.
const PROMPTS: &str = include_str!("testdata/deepseek-v4.1-flash-1214/prompts.json");

/// The one case Spice is known to render wrong, and the text its prompt lacks: a request's
/// `reasoning_content` does not reach the chat template. spiceai/spiceai#17188 passes it on, and
/// this exception goes with it: the test fails once the prompt is the encoder's.
const DROPPED: (&str, &str) = ("reasoning kept beside a tool call", "I need both tools.");

/// Every prompt is the encoder's, but for [`DROPPED`], which lacks that text and nothing else.
#[tokio::test]
async fn prompts_are_the_ones_deepseek_s_encoder_gives() {
    let cases: Vec<Value> = serde_json::from_str(PROMPTS).expect("the cases parse");
    assert!(!cases.is_empty(), "there are cases to render");
    let mut wrong = Vec::new();
    let mut dropped = 0;
    for (publisher, template) in TEMPLATES {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let model = with_template(scratch.path(), "chat_template.jinja", template).await;
        for case in &cases {
            let mut body = case["request"].clone();
            body["model"] = json!("deepseek-v4.1-flash-1214");
            let encoded = case["prompt"].as_str().expect("a case has a prompt");
            let expected = if case["case"] == DROPPED.0 {
                assert_eq!(encoded.matches(DROPPED.1).count(), 1, "{encoded:?}");
                dropped += 1;
                encoded.replace(DROPPED.1, "")
            } else {
                encoded.to_string()
            };
            match model.render_prompt(&request(body)) {
                Ok(prompt) if prompt == expected => {}
                Ok(prompt) => wrong.push(format!(
                    "{publisher}, {}:\n  rendered {prompt:?}\n  expected {expected:?}",
                    case["case"]
                )),
                Err(e) => wrong.push(format!("{publisher}, {}: {e}", case["case"])),
            }
        }
    }
    assert_eq!(dropped, TEMPLATES.len(), "{DROPPED:?} is a case");
    assert!(
        wrong.is_empty(),
        "{} prompts differ:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
