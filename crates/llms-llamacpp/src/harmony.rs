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

//! Reads a Harmony reply (gpt-oss) token by token. A reply is a run of messages, each a header
//! naming its channel and any recipient, then `<|message|>` and the body:
//!
//! ```text
//! <|channel|>analysis<|message|>…<|end|><|start|>assistant<|channel|>final<|message|>…<|return|>
//! <|channel|>commentary to=functions.get_weather <|constrain|>json<|message|>{…}<|call|>
//! ```
//!
//! The messages are read as llama.cpp's server reads them, so both engines agree: `analysis` is
//! the reasoning, `final` and a `commentary` preamble addressed to no one are the content, and a
//! message addressed to `functions.NAME`, in its role header or its channel header, is a call
//! to that tool with the body as its JSON arguments. A message addressed to anything else, such
//! as a built-in tool the request does not offer, is dropped.
//!
//! A body ends only at `<|end|>` or with the reply, so any other marker in it is text. A call's
//! arguments and a final message held to a `response_format` are JSON, which may spell a marker
//! inside a string: a call ends at `<|end|>` only once its arguments are a complete JSON value,
//! and a structured final message only with the reply.
//!
//! The markers are read as tokens, never as text, so text that spells one is only text.

use llama_cpp::{Token, Vocab};
use mistralrs_core::ToolCallResponse;

use crate::reply::{self, Block, Held, Text, call};

const START: &str = "<|start|>";
const CHANNEL: &str = "<|channel|>";
const CONSTRAIN: &str = "<|constrain|>";

/// The control tokens that mark a Harmony reply's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Markers {
    start: Token,
    channel: Token,
    message: Token,
    end: Token,
    /// `<|return|>`, which ends the reply.
    done: Token,
    call: Token,
    constrain: Token,
}

impl Markers {
    /// The markers in `vocab`, when it holds each one as a single token.
    pub(crate) fn find(vocab: Vocab<'_>) -> Option<Self> {
        let one = |text: &str| match vocab.tokenize(text, false, true).ok()?.as_slice() {
            [token] => Some(*token),
            _ => None,
        };
        Some(Self {
            start: one("<|start|>")?,
            channel: one(CHANNEL)?,
            message: one("<|message|>")?,
            end: one("<|end|>")?,
            done: one("<|return|>")?,
            call: one("<|call|>")?,
            constrain: one(CONSTRAIN)?,
        })
    }

    /// The token that ends a reply with a tool call, which a required call must leave
    /// possible.
    pub(crate) fn call(&self) -> Token {
        self.call
    }

    /// GBNF terminals matching each marker's token alone, never text that spells it, as
    /// `(start, channel, message, end, constrain)`: a grammar that let a reply spell a
    /// marker would let it write a call this reader cannot read.
    pub(crate) fn terminals(&self) -> [String; 5] {
        [
            self.start,
            self.channel,
            self.message,
            self.end,
            self.constrain,
        ]
        .map(|token| format!("<[{}]>", token.0))
    }

    /// `text` as the markers it spells, each as its token with its text, and the text between
    /// them, as a prompt tokenized with its markers as tokens holds it.
    fn spell<'t>(&self, text: &'t str) -> Vec<(Option<Token>, &'t str)> {
        reply::spell(
            text,
            &[
                (START, self.start),
                (CHANNEL, self.channel),
                ("<|message|>", self.message),
                ("<|end|>", self.end),
                ("<|return|>", self.done),
                ("<|call|>", self.call),
                (CONSTRAIN, self.constrain),
            ],
        )
    }
}

/// Where the text of the message being read goes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Route {
    /// The message's header, up to `<|message|>`.
    Header(String),
    /// An `analysis` message's body: the reply's reasoning.
    Reasoning,
    /// A `final` message's body, or a preamble's.
    Content { last: bool },
    /// The JSON arguments of a call to the tool `name`.
    Call { name: String, arguments: String },
    /// A message addressed to a tool the request does not offer.
    Dropped,
}

/// What a marker does to the reply.
#[derive(Debug)]
pub(crate) enum Mark {
    /// The reply goes on.
    Next,
    /// The reply ends with this tool call.
    Call(ToolCallResponse),
    /// The reply ends.
    Done,
}

/// Where a prompt leaves a reply that a grammar holds, as the grammar goes on from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Opened {
    /// The first message's header, before any of it: the grammar of a whole reply.
    Header,
    /// The header after `<|channel|>`.
    Channel,
    /// The header after `<|channel|>analysis`.
    AnalysisHeader,
    /// The header after `<|channel|>final`.
    FinalHeader,
    /// An analysis message's body.
    Analysis,
    /// A final message's body, before any of it.
    Final,
    /// The arguments of a call to the tool `name`, before any of them.
    Call(String),
}

/// How a grammar goes on from where a prompt leaves the reply it holds.
enum Continued {
    /// From a rule of its own.
    At(Opened),
    /// Advanced over the reply's text the prompt wrote, if it allows that text, which only
    /// the grammar can tell.
    Fed,
    /// Not at all: the grammar holds the whole reply, from its first header.
    Restart,
}

/// Reads one reply.
#[derive(Debug, Clone)]
pub(crate) struct Reader {
    markers: Markers,
    /// The tools a call may name.
    tools: Vec<String>,
    held: Held,
    route: Route,
    /// Where the grammar the reply is held to goes on from.
    opened: Opened,
    /// The reply's text the prompt wrote, which the grammar is to be advanced over before the
    /// reply goes on from it; empty when the grammar has a rule for where it goes on from.
    pending: String,
    /// The text the prompt wrote of the body of the reasoning or content message it opened,
    /// which is the start of the reply's.
    begun: String,
}

impl Reader {
    /// The chat template's generation prompt opens the reply's first message, so the reply
    /// starts in its header; [`Reader::after`] starts it where a prompt that goes further
    /// leaves it.
    pub(crate) fn new(markers: Markers, tools: Vec<String>, held: Held) -> Self {
        Self {
            markers,
            tools,
            held,
            route: Route::Header(String::new()),
            opened: Opened::Header,
            pending: String::new(),
            begun: String::new(),
        }
    }

    /// Starts the reply where the rendered `prompt` leaves it. A stock gpt-oss template ends
    /// its generation prompt at `<|start|>assistant`, in the header of the reply's first
    /// message. A custom one may go on to name that message's channel, or to open its body,
    /// as `<|start|>assistant<|channel|>final<|message|>` does, and the reply then goes on in
    /// that header or body. The prompt is tokenized with the markers it spells as their
    /// tokens, so its text marks what the model reads, and the whole prompt is read here as
    /// a reply is, from its first `<|start|>`: a marker marks only where it would in a reply,
    /// so `<|start|>` in a body, or `<|end|>` inside a call's unfinished JSON arguments, is
    /// text, and a call goes on from the arguments the prompt began. Each header is read from
    /// after its role, as the header after a stock prompt's `<|start|>assistant` is. The engine
    /// hands over what the template's generation prompt adds after the conversation, whose
    /// messages the template closes, so an earlier turn's body, which a reply's rules would
    /// read on past its `<|end|>`, is not read at all.
    ///
    /// A reply held to a grammar goes on from where the prompt leaves it only where the
    /// grammar can too: from a rule of the grammar's own ([`Reader::opened`]), or once the
    /// grammar is advanced over the reply's text the prompt wrote ([`Reader::pending`]), which
    /// [`Reader::begin`] is told the outcome of. From a message the grammar does not allow
    /// there, such as a final message before a required call, the grammar holds the whole
    /// reply from its first header, so the reply is read from a header.
    pub(crate) fn after(mut self, prompt: &str) -> Self {
        let Some(first) = prompt.find(START) else {
            return self;
        };
        // Whether the text read next starts with a message's role, and where the header of
        // the message the prompt leaves open starts.
        let (mut role, mut header_from, mut at) = (false, first, first);
        for (token, text) in self.markers.spell(&prompt[first..]) {
            let next = at + text.len();
            match token {
                Some(token) if self.marks(token, "") => {
                    role = token == self.markers.start;
                    self.begun.clear();
                    if !matches!(self.mark(token), Mark::Next) {
                        // The message is closed, so the reply starts a new one.
                        self.route = Route::Header(String::new());
                    }
                    if self.in_fresh_header() {
                        header_from = next;
                    }
                }
                _ => {
                    let mut text = text;
                    if std::mem::take(&mut role) {
                        let role = word(text).len();
                        text = &text[role..];
                        if self.in_fresh_header() {
                            header_from = at + role;
                        }
                    }
                    if matches!(self.route, Route::Reasoning | Route::Content { .. }) {
                        self.begun.push_str(text);
                    }
                    self.text(text);
                }
            }
            at = next;
        }
        if self.held != Held::Nothing {
            match self.continued() {
                Continued::At(opened) => self.opened = opened,
                Continued::Fed => self.pending = prompt[header_from..].to_string(),
                Continued::Restart => self.restart(),
            }
        }
        self
    }

    /// Changes each text of the reply that [`Reader::after`] read from the prompt, as the client
    /// gets it.
    pub(crate) fn with_begun(mut self, change: impl Fn(&mut String)) -> Self {
        change(&mut self.begun);
        match &mut self.route {
            Route::Header(header) => change(header),
            Route::Call { name, arguments } => [name, arguments].into_iter().for_each(change),
            Route::Reasoning | Route::Content { .. } | Route::Dropped => {}
        }
        self
    }

    /// Whether the reply is at the start of a message's header.
    fn in_fresh_header(&self) -> bool {
        matches!(&self.route, Route::Header(header) if header.is_empty())
    }

    /// How the grammar the reply is held to goes on from where the prompt leaves the reply.
    fn continued(&self) -> Continued {
        let reply = self.held == Held::Reply;
        match &self.route {
            Route::Header(header) if header.is_empty() => Continued::At(Opened::Header),
            Route::Header(header) if header == CHANNEL => Continued::At(Opened::Channel),
            Route::Header(header) if header == "<|channel|>analysis" => {
                Continued::At(Opened::AnalysisHeader)
            }
            Route::Header(header) if reply && header == "<|channel|>final" => {
                Continued::At(Opened::FinalHeader)
            }
            Route::Reasoning => Continued::At(Opened::Analysis),
            Route::Content { last: true } if reply && self.begun.is_empty() => {
                Continued::At(Opened::Final)
            }
            Route::Call { name, arguments } if !reply && arguments.is_empty() => {
                Continued::At(Opened::Call(name.clone()))
            }
            // Any other header, a final message whose body the prompt began under a structured
            // reply, or a call whose arguments it began under a required one: the grammar
            // allows them as far as it allows their text.
            Route::Header(_) => Continued::Fed,
            Route::Content { last: true } if reply => Continued::Fed,
            Route::Call { .. } if !reply => Continued::Fed,
            // A preamble, a dropped call, a final message before a required call, or a call
            // before a structured reply: the grammar allows none of them there.
            _ => Continued::Restart,
        }
    }

    /// Starts the reply in a header, with nothing begun.
    fn restart(&mut self) {
        self.route = Route::Header(String::new());
        self.pending.clear();
        self.begun.clear();
    }

    /// Where the grammar the reply is held to goes on from, as [`Reader::after`] found it.
    pub(crate) fn opened(&self) -> &Opened {
        &self.opened
    }

    /// The reply's text the prompt wrote, which the grammar is to be advanced over before the
    /// reply goes on from where the prompt left it; empty when there is none to advance over.
    pub(crate) fn pending(&self) -> &str {
        &self.pending
    }

    /// Starts the reply where the prompt left it when it `goes_on` from there, as it does
    /// unless the grammar would not be advanced over [`Reader::pending`], and returns the text
    /// the prompt began the opened message's body with, to send first. Otherwise the reply
    /// starts in a header, where the grammar, built again at its root, holds it.
    pub(crate) fn begin(&mut self, goes_on: bool) -> String {
        if !goes_on {
            self.restart();
        }
        self.pending.clear();
        std::mem::take(&mut self.begun)
    }

    pub(crate) fn markers(&self) -> &Markers {
        &self.markers
    }

    /// Whether `token` is a marker here, rather than text of the body it is in. `held` is the
    /// body's text that has not reached the reader yet, as a stop sequence holds it back.
    pub(crate) fn marks(&self, token: Token, held: &str) -> bool {
        let m = &self.markers;
        if token == m.done || token == m.call {
            return true;
        }
        match &self.route {
            Route::Header(_) => {
                [m.start, m.channel, m.message, m.end, m.constrain].contains(&token)
            }
            Route::Call { arguments, .. } => {
                token == m.end && is_json(&format!("{arguments}{held}"))
            }
            Route::Content { last: true } if self.held == Held::Reply => false,
            Route::Reasoning | Route::Content { .. } | Route::Dropped => token == m.end,
        }
    }

    /// Whether the reply is in a header, whose text is read here rather than sent.
    pub(crate) fn in_header(&self) -> bool {
        matches!(self.route, Route::Header(_))
    }

    /// Whether a grammar holds the token that comes next.
    pub(crate) fn in_grammar(&self) -> bool {
        self.held != Held::Nothing
    }

    /// Reads `token`, a marker.
    pub(crate) fn mark(&mut self, token: Token) -> Mark {
        let m = self.markers;
        if let Route::Header(header) = &mut self.route {
            if token == m.channel {
                header.push_str(CHANNEL);
            } else if token == m.constrain {
                header.push_str(CONSTRAIN);
            } else if token == m.message {
                self.route = route(header, &self.tools);
            } else if token == m.start || token == m.end {
                header.clear();
            } else {
                return Mark::Done;
            }
            return Mark::Next;
        }
        if let Route::Call { name, arguments } = &mut self.route {
            return Mark::Call(call(std::mem::take(name), arguments.trim()));
        }
        if token == m.done || token == m.call {
            return Mark::Done;
        }
        // `<|end|>` closes the message, and the next one's header follows.
        self.route = Route::Header(String::new());
        Mark::Next
    }

    /// The call a reply that ends without its `<|call|>`, at a stop sequence or the token
    /// budget, still makes: one whose arguments are already a complete JSON value, as
    /// llama.cpp's server reads it.
    pub(crate) fn finish(&mut self) -> Option<ToolCallResponse> {
        match &mut self.route {
            Route::Call { name, arguments } if is_json(arguments) => {
                Some(call(std::mem::take(name), arguments.trim()))
            }
            _ => None,
        }
    }

    /// Where in the reply the reader is. A Harmony reply has no text between messages.
    pub(crate) fn block(&self) -> Block {
        match &self.route {
            Route::Header(_) => Block::Header,
            Route::Reasoning => Block::Reasoning,
            Route::Content { .. } | Route::Call { .. } | Route::Dropped => Block::Body,
        }
    }

    /// Where text read now goes ([`Reader::text`]), without reading it.
    pub(crate) fn goes_to(&self) -> Text {
        match &self.route {
            Route::Reasoning => Text::Reasoning,
            Route::Content { .. } => Text::Content,
            Route::Header(_) | Route::Call { .. } | Route::Dropped => Text::Held,
        }
    }

    /// Reads `text`, which is not a marker, and says where it goes.
    pub(crate) fn text(&mut self, text: &str) -> Text {
        match &mut self.route {
            Route::Header(header) => header.push_str(text),
            Route::Call { arguments, .. } => arguments.push_str(text),
            Route::Reasoning | Route::Content { .. } | Route::Dropped => {}
        }
        self.goes_to()
    }
}

/// The text of `prompt` a reply is read from ([`Reader::after`]): what the generation prompt
/// adds after the `conversation` the template renders without it, whose messages the template
/// closes, or, when the conversation leaves a message open, as when the template writes the
/// reply's role header whatever is asked for, from that message's `<|start|>`. The whole
/// prompt when the template adds nothing, or renders the conversation differently without a
/// generation prompt.
pub(crate) fn reply_text<'p>(
    markers: &Markers,
    prompt: &'p str,
    conversation: Option<&str>,
) -> &'p str {
    let Some(at) = conversation
        .filter(|conversation| {
            conversation.len() < prompt.len() && prompt.starts_with(conversation)
        })
        .map(str::len)
    else {
        return prompt;
    };
    match open_message(markers, &prompt[..at]) {
        Some(from) => &prompt[from..],
        None => &prompt[at..],
    }
}

/// Where the message `conversation` leaves open starts, at its `<|start|>`, or `None` when its
/// last message is closed. The conversation is read by the rules of a reply without a
/// grammar, under which a body ends only at its `<|end|>`, so a `<|start|>` a body spells is
/// the body's and opens nothing.
fn open_message(markers: &Markers, conversation: &str) -> Option<usize> {
    let mut reader = Reader::new(*markers, Vec::new(), Held::Nothing);
    let (mut open, mut at) = (None, 0);
    for (token, text) in markers.spell(conversation) {
        match token {
            Some(token) if reader.marks(token, "") => {
                let closed = !matches!(reader.mark(token), Mark::Next);
                if token == markers.start {
                    open = Some(at);
                } else if closed || token == markers.end {
                    open = None;
                }
            }
            _ => {
                reader.text(text);
            }
        }
        at += text.len();
    }
    open
}

/// Where the body of a message with `header` goes.
fn route(header: &str, tools: &[String]) -> Route {
    let channel = header
        .rfind(CHANNEL)
        .map(|at| word(&header[at + CHANNEL.len()..]));
    // `to=assistant` addresses the reply itself, as a stray `commentary` header before a
    // message sometimes does.
    let recipient = header
        .match_indices("to=")
        .filter(|&(at, _)| at == 0 || header[..at].ends_with(char::is_whitespace))
        .map(|(at, _)| recipient(&header[at + 3..]))
        .filter(|&r| r != "assistant")
        .last();
    match recipient {
        Some(recipient) => match recipient.strip_prefix("functions.") {
            Some(name) if tools.iter().any(|t| t == name) => Route::Call {
                name: name.to_string(),
                arguments: String::new(),
            },
            _ => Route::Dropped,
        },
        None => match channel {
            Some("analysis") => Route::Reasoning,
            Some("final") => Route::Content { last: true },
            _ => Route::Content { last: false },
        },
    }
}

/// Whether `text` is one complete JSON value.
fn is_json(text: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(text).is_ok()
}

/// The channel name `text` starts with.
fn word(text: &str) -> &str {
    let end = text
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
        .unwrap_or(text.len());
    &text[..end]
}

/// The recipient `text` starts with: up to whitespace or the next marker.
fn recipient(text: &str) -> &str {
    let end = text
        .find(|c: char| c.is_whitespace() || c == '<')
        .unwrap_or(text.len());
    &text[..end]
}

/// Markers for tests, as a vocabulary with them as tokens 1 to 7 would hold them.
#[cfg(test)]
pub(crate) const TEST_MARKERS: Markers = Markers {
    start: Token(1),
    channel: Token(2),
    message: Token(3),
    end: Token(4),
    done: Token(5),
    call: Token(6),
    constrain: Token(7),
};

/// A reply as [`TEST_MARKERS`] spell it: each marker as its token, with its text, and the text
/// between markers.
#[cfg(test)]
pub(crate) fn spell(reply: &str) -> Vec<(Option<Token>, String)> {
    TEST_MARKERS
        .spell(reply)
        .into_iter()
        .map(|(token, text)| (token, text.to_string()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reasoning, the content and the call `reply` reads as, and whether it ended.
    fn read(reply: &str, tools: &[&str]) -> (String, String, Option<(String, String)>, bool) {
        read_as(reply, tools, Held::Nothing)
    }

    fn read_as(
        reply: &str,
        tools: &[&str],
        held: Held,
    ) -> (String, String, Option<(String, String)>, bool) {
        let tools = tools.iter().map(ToString::to_string).collect();
        let mut reader = Reader::new(TEST_MARKERS, tools, held);
        let (mut reasoning, mut content) = (String::new(), String::new());
        for (token, text) in spell(reply) {
            if let Some(token) = token
                && reader.marks(token, "")
            {
                match reader.mark(token) {
                    Mark::Next => continue,
                    Mark::Call(call) => {
                        let called = (call.function.name, call.function.arguments);
                        return (reasoning, content, Some(called), true);
                    }
                    Mark::Done => return (reasoning, content, None, true),
                }
            }
            match reader.text(&text) {
                Text::Reasoning => reasoning.push_str(&text),
                Text::Content => content.push_str(&text),
                Text::Held => {}
            }
        }
        (reasoning, content, None, false)
    }

    fn answer(reasoning: &str, content: &str) -> (String, String, Option<(String, String)>, bool) {
        (reasoning.to_string(), content.to_string(), None, true)
    }

    fn called(
        reasoning: &str,
        name: &str,
        arguments: &str,
    ) -> (String, String, Option<(String, String)>, bool) {
        let call = Some((name.to_string(), arguments.to_string()));
        (reasoning.to_string(), String::new(), call, true)
    }

    #[test]
    fn analysis_is_the_reasoning_and_final_the_content() {
        assert_eq!(
            read(
                "<|channel|>analysis<|message|>Add them.<|end|><|start|>assistant<|channel|>final<|message|>4<|return|>",
                &[]
            ),
            answer("Add them.", "4")
        );
        assert_eq!(
            read("<|channel|>final<|message|>Hi<|return|>", &[]),
            answer("", "Hi")
        );
    }

    #[test]
    fn a_call_is_read_from_its_role_or_its_channel_header() {
        let tools = ["get_weather"];
        assert_eq!(
            read(
                "<|channel|>analysis<|message|>Look it up.<|end|><|start|>assistant<|channel|>commentary to=functions.get_weather <|constrain|>json<|message|>{\"city\":\"SF\"}<|call|>",
                &tools
            ),
            called("Look it up.", "get_weather", "{\"city\":\"SF\"}")
        );
        assert_eq!(
            read(
                "<|channel|>analysis<|message|>x<|end|><|start|>assistant to=functions.get_weather<|channel|>commentary json<|message|>{}<|call|>",
                &tools
            ),
            called("x", "get_weather", "{}")
        );
        // from the analysis channel too, as llama.cpp's server reads one
        assert_eq!(
            read(
                "<|channel|>analysis to=functions.get_weather<|message|> {\"a\":1} <|call|>",
                &tools
            ),
            called("", "get_weather", "{\"a\":1}")
        );
    }

    #[test]
    fn a_preamble_is_content_and_a_call_to_a_tool_not_offered_is_dropped() {
        assert_eq!(
            read(
                "<|channel|>commentary<|message|>Checking. <|end|><|start|>assistant<|channel|>commentary to=functions.get_weather<|message|>{}<|call|>",
                &["get_weather"]
            ),
            (
                String::new(),
                "Checking. ".to_string(),
                Some(("get_weather".to_string(), "{}".to_string())),
                true
            )
        );
        // a built-in tool, and a function the request does not offer
        assert_eq!(
            read(
                "<|channel|>analysis to=browser.search<|message|>{\"q\":1}<|call|>",
                &["get_weather"]
            ),
            answer("", "")
        );
        assert_eq!(
            read(
                "<|channel|>commentary to=functions.get_time<|message|>{}<|end|><|start|>assistant<|channel|>final<|message|>ok<|return|>",
                &["get_weather"]
            ),
            answer("", "ok")
        );
    }

    #[test]
    fn a_stray_commentary_header_addressed_to_the_reply_is_skipped() {
        assert_eq!(
            read(
                "<|channel|>commentary to=assistant<|channel|>analysis<|message|>think<|end|><|start|>assistant<|channel|>commentary<|channel|>final<|message|>done<|return|>",
                &[]
            ),
            answer("think", "done")
        );
    }

    #[test]
    fn marker_text_in_a_body_is_text() {
        // `<|message|>` and `<|constrain|>` as tokens in a body mark nothing
        assert_eq!(
            read(
                "<|channel|>final<|message|>a<|message|>b<|constrain|>c<|return|>",
                &[]
            ),
            answer("", "a<|message|>b<|constrain|>c")
        );
    }

    #[test]
    fn a_body_ends_only_at_its_end_marker() {
        // as llama.cpp's server reads a body: up to `<|end|>`
        assert_eq!(
            read(
                "<|channel|>analysis<|message|>r<|channel|>final<|message|>c<|end|><|start|>assistant<|channel|>final<|message|>d<|return|>",
                &[]
            ),
            answer("r<|channel|>final<|message|>c", "d")
        );
        assert_eq!(
            read("<|channel|>final<|message|>a<|start|>b<|return|>", &[]),
            answer("", "a<|start|>b")
        );
    }

    #[test]
    fn json_may_spell_an_end_marker_inside_a_string() {
        // a call's arguments end at `<|end|>` only once they are complete
        assert_eq!(
            read(
                "<|channel|>commentary to=functions.f<|message|>{\"s\":\"a<|end|>b\"}<|call|>",
                &["f"]
            ),
            called("", "f", "{\"s\":\"a<|end|>b\"}")
        );
        assert_eq!(
            read(
                "<|channel|>commentary to=functions.f<|message|>{\"s\":1}<|end|><|start|>assistant<|channel|>final<|message|>x<|return|>",
                &["f"]
            ),
            called("", "f", "{\"s\":1}")
        );
        // a final message held to a schema ends only with the reply
        assert_eq!(
            read_as(
                "<|channel|>final<|message|>{\"s\":\"<|end|>\"}<|return|>",
                &[],
                Held::Reply
            ),
            answer("", "{\"s\":\"<|end|>\"}")
        );
        assert_eq!(
            read_as(
                "<|channel|>final<|message|>a<|end|><|start|>assistant<|channel|>final<|message|>b<|return|>",
                &[],
                Held::Nothing
            ),
            answer("", "ab")
        );
    }

    #[test]
    fn a_call_is_complete_with_the_text_a_stop_sequence_holds_back() {
        // a stop sequence that may begin at `}` holds it back, yet the arguments it closes are
        // complete, so the `<|end|>` after them ends the call
        let mut reader = Reader::new(TEST_MARKERS, vec!["f".to_string()], Held::Nothing);
        for (token, text) in spell("<|channel|>commentary to=functions.f<|message|>") {
            match token {
                Some(token) => {
                    reader.mark(token);
                }
                None => {
                    reader.text(&text);
                }
            }
        }
        reader.text("{");
        assert!(
            !reader.marks(TEST_MARKERS.end, ""),
            "`{{` alone is not complete"
        );
        assert!(reader.marks(TEST_MARKERS.end, "}"));
    }

    #[test]
    fn a_reply_that_ends_after_complete_arguments_still_makes_its_call() {
        let mut reader = Reader::new(TEST_MARKERS, vec!["f".to_string()], Held::Nothing);
        for (token, text) in spell("<|channel|>commentary to=functions.f<|message|>") {
            match token {
                Some(token) => {
                    reader.mark(token);
                }
                None => {
                    reader.text(&text);
                }
            }
        }
        reader.text("{\"a\":");
        assert!(
            reader.finish().is_none(),
            "arguments cut short make no call"
        );
        reader.text("1} ");
        let call = reader.finish().expect("complete arguments make a call");
        assert_eq!(
            (
                call.function.name.as_str(),
                call.function.arguments.as_str()
            ),
            ("f", "{\"a\":1}")
        );
    }

    #[test]
    fn a_grammar_holds_the_whole_reply_from_its_first_header() {
        // a preamble before a structured final message would be content outside its schema
        for held in [Held::Reply, Held::Call] {
            let mut reader = Reader::new(TEST_MARKERS, Vec::new(), held);
            assert!(reader.in_grammar() && reader.in_header());
            reader.mark(TEST_MARKERS.channel);
            reader.text("commentary");
            reader.mark(TEST_MARKERS.message);
            assert!(reader.in_grammar(), "{held:?} holds a preamble too");
        }
        let free = Reader::new(TEST_MARKERS, Vec::new(), Held::Nothing);
        assert!(!free.in_grammar());
    }

    #[test]
    fn a_reply_goes_on_from_the_message_its_prompt_opened() {
        let after = |prompt: &str, held: Held| {
            Reader::new(TEST_MARKERS, vec!["f".to_string()], held)
                .after(prompt)
                .route
        };
        // a prompt whose last message is closed leaves the reply to start a new one
        assert_eq!(
            after("<|start|>user<|message|>Hi<|end|>", Held::Nothing),
            Route::Header(String::new())
        );
        // a call goes on from the arguments the prompt began
        assert_eq!(
            after(
                "<|start|>assistant to=functions.f<|channel|>commentary json<|message|>{\"a\":",
                Held::Nothing
            ),
            Route::Call {
                name: "f".to_string(),
                arguments: "{\"a\":".to_string()
            }
        );
        // as in a generated call, `<|end|>` in arguments that are not yet complete JSON is
        // text, and once they are complete it closes the call
        assert_eq!(
            after(
                "<|start|>assistant to=functions.f<|channel|>commentary json<|message|>{\"note\":\"<|end|>\",\"city\":",
                Held::Nothing
            ),
            Route::Call {
                name: "f".to_string(),
                arguments: "{\"note\":\"<|end|>\",\"city\":".to_string()
            }
        );
        assert_eq!(
            after(
                "<|start|>assistant to=functions.f<|channel|>commentary json<|message|>{\"a\":1}<|end|>",
                Held::Nothing
            ),
            Route::Header(String::new())
        );
        // `<|start|>` in a body the prompt opened is text there, as in a reply, so it starts
        // no message: not in a call's arguments, nor in a final message
        assert_eq!(
            [
                "<|start|>assistant to=functions.f<|channel|>commentary json<|message|>{\"note\":\"<|start|>x\",\"city\":",
                "<|start|>assistant<|channel|>final<|message|>Answer: <|start|>",
            ]
            .map(|prompt| after(prompt, Held::Nothing)),
            [
                Route::Call {
                    name: "f".to_string(),
                    arguments: "{\"note\":\"<|start|>x\",\"city\":".to_string()
                },
                Route::Content { last: true }
            ]
        );
        // a call the prompt made and its result are closed, so the reply starts in the header
        // after the generation prompt's role
        assert_eq!(
            after(
                "<|start|>user<|message|>Weather?<|end|><|start|>assistant to=functions.f<|channel|>commentary json<|message|>{\"a\":1}<|call|><|start|>functions.f to=assistant<|channel|>commentary<|message|>{\"t\":2}<|end|><|start|>assistant",
                Held::Nothing
            ),
            Route::Header(String::new())
        );
        // a grammar goes on from a message it allows there, so the reply does too; from one
        // it does not, such as a final message before a required call, the grammar holds the
        // whole reply, and the reply starts in a header
        assert_eq!(
            after("<|start|>assistant<|channel|>final<|message|>", Held::Reply),
            Route::Content { last: true }
        );
        assert_eq!(
            after("<|start|>assistant<|channel|>final<|message|>", Held::Call),
            Route::Header(String::new())
        );
    }

    /// A body the prompt began, under a grammar, goes on only as far as the grammar allows its
    /// text, which the decode thread tries: the reader keeps where the prompt left the reply,
    /// hands over the reply's text the prompt wrote, and starts in a header if the grammar
    /// would not take it. The text the prompt began a reasoning or content body with is sent
    /// first.
    #[test]
    fn a_body_the_prompt_began_goes_on_as_far_as_the_grammar_allows_its_text() {
        let prompt = "<|start|>user<|message|>Hi<|end|><|start|>assistant<|channel|>final<|message|>{\"answer\":\"Ly";
        let reader = Reader::new(TEST_MARKERS, Vec::new(), Held::Reply).after(prompt);
        assert_eq!(
            (reader.route.clone(), reader.opened(), reader.pending()),
            (
                Route::Content { last: true },
                &Opened::Header,
                "<|channel|>final<|message|>{\"answer\":\"Ly"
            )
        );
        let (mut taken, mut refused) = (reader.clone(), reader);
        assert_eq!(taken.begin(true), "{\"answer\":\"Ly");
        assert_eq!(
            (taken.route, taken.pending),
            (Route::Content { last: true }, String::new())
        );
        assert_eq!(refused.begin(false), "");
        assert_eq!(refused.route, Route::Header(String::new()));
        // a call's arguments the prompt began are the call's, not text to send
        let mut call = Reader::new(TEST_MARKERS, vec!["f".to_string()], Held::Call)
            .after("<|start|>assistant<|channel|>commentary to=functions.f<|message|>{\"a\":");
        assert_eq!(
            call.pending(),
            "<|channel|>commentary to=functions.f<|message|>{\"a\":"
        );
        assert_eq!(call.begin(true), "");
        assert_eq!(
            call.route,
            Route::Call {
                name: "f".to_string(),
                arguments: "{\"a\":".to_string()
            }
        );
        // without a grammar the reply goes on from the prompt, and its begun text is sent
        let mut free = Reader::new(TEST_MARKERS, Vec::new(), Held::Nothing)
            .after("<|start|>assistant<|channel|>analysis<|message|>Think: ");
        assert_eq!(free.pending(), "");
        assert_eq!(free.begin(true), "Think: ");
        assert_eq!(free.route, Route::Reasoning);
    }

    /// What the prompt holds only for the tokenizer is no part of what the client gets: the
    /// text, name and arguments the prompt began.
    #[test]
    fn what_a_prompt_began_can_be_changed_for_the_client() {
        let begun = |prompt: &str| {
            let mut reader = Reader::new(TEST_MARKERS, vec!["f".to_string()], Held::Nothing)
                .after(prompt)
                .with_begun(|text| *text = text.replace('#', ""));
            (reader.begin(true), reader.route)
        };
        assert_eq!(
            begun("<|start|>assistant<|channel|>final<|message|>a <|en#d|>"),
            ("a <|end|>".to_string(), Route::Content { last: true })
        );
        assert_eq!(
            begun(
                "<|start|>assistant<|channel|>commentary to=functions.f<|message|>{\"a\":\"<|en#d|>"
            ),
            (
                String::new(),
                Route::Call {
                    name: "f".to_string(),
                    arguments: "{\"a\":\"<|end|>".to_string()
                }
            )
        );
        assert_eq!(
            begun("<|start|>assistant to=functions.#f").1,
            Route::Header(" to=functions.f".to_string())
        );
    }

    #[test]
    fn a_reply_is_read_from_what_the_generation_prompt_adds() {
        let text = |prompt: &str, conversation: Option<&str>| {
            reply_text(&TEST_MARKERS, prompt, conversation).to_string()
        };
        let conversation = "<|start|>user<|message|>Say <|end|><|start|> verbatim.<|end|>";
        let added = format!("{conversation}<|start|>assistant<|channel|>final<|message|>");
        assert_eq!(
            text(&added, Some(conversation)),
            "<|start|>assistant<|channel|>final<|message|>"
        );
        // the role header written whatever is asked for: from the message it opens, whatever
        // `<|start|>` its body spells, in the conversation or in what the generation prompt adds
        let split = format!("{conversation}<|start|>assistant");
        assert_eq!(
            text(
                &format!("{split}<|channel|>final<|message|>Note: <|start|>!"),
                Some(&split)
            ),
            "<|start|>assistant<|channel|>final<|message|>Note: <|start|>!"
        );
        let always = format!("{split}<|channel|>final<|message|>Note: <|start|>");
        assert_eq!(
            text(&format!("{always}!"), Some(&always)),
            "<|start|>assistant<|channel|>final<|message|>Note: <|start|>!"
        );
        // nothing added, a conversation rendered differently, or none at all: the whole prompt
        for conversation in [Some(added.as_str()), Some("<|start|>system"), None] {
            assert_eq!(text(&added, conversation), added);
        }
    }

    /// What a generation prompt adds is read by a reply's rules, so the markers a prefill's
    /// JSON spells are the prefill's, `<|end|><|start|>` included: in a structured reply's final
    /// message, which reads `<|end|>` as text, and in a call's unfinished arguments.
    #[test]
    fn a_prefill_keeps_the_markers_its_json_spells() {
        let structured = Reader::new(TEST_MARKERS, Vec::new(), Held::Reply).after(
            "<|start|>assistant<|channel|>final<|message|>{\"note\":\"<|end|><|start|>\",\"answer\":\"Ly",
        );
        assert_eq!(
            (
                structured.route.clone(),
                structured.pending(),
                structured.begun.as_str()
            ),
            (
                Route::Content { last: true },
                "<|channel|>final<|message|>{\"note\":\"<|end|><|start|>\",\"answer\":\"Ly",
                "{\"note\":\"<|end|><|start|>\",\"answer\":\"Ly"
            )
        );
        let call = Reader::new(TEST_MARKERS, vec!["f".to_string()], Held::Call).after(
            "<|start|>assistant<|channel|>commentary to=functions.f<|message|>{\"a\":\"<|end|><|start|>",
        );
        assert_eq!(
            call.route,
            Route::Call {
                name: "f".to_string(),
                arguments: "{\"a\":\"<|end|><|start|>".to_string()
            }
        );
    }

    #[test]
    fn a_reply_that_runs_out_mid_call_makes_no_call() {
        assert_eq!(
            read(
                "<|channel|>commentary to=functions.f<|message|>{\"a\":",
                &["f"]
            ),
            (String::new(), String::new(), None, false)
        );
    }
}
