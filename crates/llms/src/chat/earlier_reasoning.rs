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

//! The reasoning of an earlier assistant turn, which a client sends back in the message's
//! `reasoning_content`, given to a local model's chat template as llama-server gives it.
//!
//! llama-server passes `reasoning_content` to every template (`common/chat.cpp`), and the
//! templates of Qwen3, `DeepSeek`, GLM, Kimi and others read it there. gpt-oss's Harmony
//! template reads `thinking` instead, so for that template alone llama-server also copies the
//! reasoning to `thinking` (`common/parsers/gpt-oss.cpp`). Other templates are not given
//! `thinking`: some read that key with another meaning.

use either::Either;
use indexmap::IndexMap;
use mistralrs::MessageContent;
use mistralrs_core::reasoning_parsers::harmony::is_harmony_template;

/// The key of a template message that holds an earlier turn's reasoning, for every template.
pub(crate) const REASONING_CONTENT: &str = "reasoning_content";

/// The key gpt-oss's template reads an earlier turn's reasoning from.
const THINKING: &str = "thinking";

/// How a chat template reads the reasoning of an earlier assistant turn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EarlierReasoning {
    /// From `reasoning_content` alone.
    #[default]
    ReasoningContent,
    /// As gpt-oss's Harmony template reads it: from `thinking`, which it renders as the
    /// analysis before a tool call that no final answer follows. The template refuses a
    /// message with tool calls that has both `content` and `thinking`, so such a message
    /// loses its `content`, as llama-server drops it.
    Harmony,
}

impl EarlierReasoning {
    /// How `template` reads it, by whether `template` writes Harmony.
    #[must_use]
    pub fn of(template: &str) -> Self {
        if is_harmony_template(template) {
            Self::Harmony
        } else {
            Self::ReasoningContent
        }
    }

    /// Fits the messages a template renders, as [`super::message_to_mistral`] converts them,
    /// to how the template reads an earlier turn's reasoning.
    pub fn fit(self, messages: &mut [IndexMap<String, MessageContent>]) {
        if self != Self::Harmony {
            return;
        }
        for message in messages {
            let Some(reasoning) = message.get(REASONING_CONTENT).cloned() else {
                continue;
            };
            let calls = matches!(
                message.get("tool_calls"),
                Some(Either::Right(calls)) if !calls.is_empty()
            );
            if calls {
                message.shift_remove("content");
            }
            message.insert(THINKING.to_string(), reasoning);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text(text: &str) -> MessageContent {
        Either::Left(text.to_string())
    }

    fn assistant(calls: bool) -> IndexMap<String, MessageContent> {
        let mut message = IndexMap::from([
            ("role".to_string(), text("assistant")),
            ("content".to_string(), text("Let me check.")),
            (REASONING_CONTENT.to_string(), text("I call get_weather.")),
        ]);
        if calls {
            message.insert(
                "tool_calls".to_string(),
                Either::Right(vec![IndexMap::from([
                    ("id".to_string(), json!("call-1")),
                    ("type".to_string(), json!("function")),
                    (
                        "function".to_string(),
                        json!({ "name": "get_weather", "arguments": "{}" }),
                    ),
                ])]),
            );
        }
        message
    }

    #[test]
    fn only_a_harmony_template_reads_thinking() {
        assert_eq!(
            EarlierReasoning::of("{{ '<|start|>assistant<|channel|>final<|message|>' }}"),
            EarlierReasoning::Harmony
        );
        assert_eq!(
            EarlierReasoning::of("{{ '<think>' }}{{ message.reasoning_content }}"),
            EarlierReasoning::ReasoningContent
        );
    }

    #[test]
    fn a_harmony_call_gets_thinking_without_content() {
        let mut messages = vec![assistant(true), assistant(false)];
        EarlierReasoning::Harmony.fit(&mut messages);
        assert_eq!(
            messages[0].get(THINKING),
            Some(&text("I call get_weather."))
        );
        assert_eq!(messages[0].get("content"), None);
        // A final answer keeps its content; the template reads it.
        assert_eq!(
            messages[1].get(THINKING),
            Some(&text("I call get_weather."))
        );
        assert_eq!(messages[1].get("content"), Some(&text("Let me check.")));
    }

    #[test]
    fn other_templates_get_the_messages_as_they_are() {
        let mut messages = vec![assistant(true)];
        let before = messages.clone();
        EarlierReasoning::ReasoningContent.fit(&mut messages);
        assert_eq!(messages, before);
    }
}
