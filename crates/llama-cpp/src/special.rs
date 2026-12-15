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

//! Splits a text in which some spellings of special tokens are the tokens and others are only
//! text, as a chat prompt is when a user's message spells `<|im_start|>`.
//!
//! llama.cpp reads every spelling in a text as the token, or none but the added tokens. So a
//! spelling that is only text is broken with a character no token holds
//! ([`Markup::breaks`]), llama.cpp splits the whole text by its own rules, and the tokens of
//! that character are left out of what it gives ([`Vocab::tokenize_broken`]).

use std::collections::BTreeSet;
use std::ops::Range;

use aho_corasick::AhoCorasick;
use snafu::{ResultExt, ensure};

use crate::{BrokenSpellingSnafu, Result, SpecialTokensSnafu, Token, Vocab, sys};

/// A token llama.cpp finds in a text by its spelling, before it splits the rest of the text
/// into tokens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecialToken {
    pub token: Token,
    pub text: String,
    /// Whether llama.cpp finds it in any text, as a token added to the vocabulary, and not
    /// only with `parse_special`, as a control token. This is not whether it is markup:
    /// llama.cpp reads gpt-oss's `<|start|>` and Gemma 4's `<|tool_call>` as added tokens.
    pub added: bool,
    /// Whether it ends a reply.
    pub ends: bool,
}

impl SpecialToken {
    /// Whether the token is markup in a chat that `templates` render, and so not for a
    /// message's text to write.
    fn is_markup(&self, templates: &[&str]) -> bool {
        let text = self.text.as_str();
        // One character reads the same whether or not it is the token, and white space is never
        // markup. A token such as GLM-4.6's `/nothink` is a switch its users are told to type.
        if text.chars().nth(1).is_none() || text.trim().is_empty() || text.starts_with('/') {
            return false;
        }
        // Some vocabularies hold HTML tags and runs of white space as added tokens, which text
        // is meant to be read as. One is markup when a template writes it, or it is written as
        // the rest of a format's is: gpt-oss's template never writes its `<|constrain|>`.
        !self.added
            || text.starts_with("<|")
            || text.ends_with("|>")
            || templates.iter().any(|template| template.contains(text))
    }
}

/// The special tokens that are a chat's markup: the control tokens, and the added tokens that
/// its templates write or that are written as markup is.
#[derive(Debug, Clone)]
pub struct Markup {
    tokens: Vec<SpecialToken>,
    /// Finds every spelling of `tokens` in a text, by its position.
    find: AhoCorasick,
    /// The characters that a spelling starts with.
    starts: BTreeSet<char>,
}

impl Markup {
    /// The markup among `special`, for chats rendered with `templates`.
    pub fn new(special: Vec<SpecialToken>, templates: &[&str]) -> Result<Self> {
        let is_markup = |special: &SpecialToken| special.is_markup(templates);
        Self::of(special.into_iter().filter(is_markup).collect())
    }

    /// The part of this markup that `keep` returns true for.
    pub fn only(&self, keep: impl Fn(&SpecialToken) -> bool) -> Result<Self> {
        Self::of(
            self.tokens
                .iter()
                .filter(|token| keep(token))
                .cloned()
                .collect(),
        )
    }

    fn of(tokens: Vec<SpecialToken>) -> Result<Self> {
        let find = AhoCorasick::new(tokens.iter().map(|token| &token.text));
        Ok(Self {
            find: find.context(SpecialTokensSnafu)?,
            starts: tokens
                .iter()
                .filter_map(|t| t.text.chars().next())
                .collect(),
            tokens,
        })
    }

    /// Where `text` spells markup, in order, where spellings overlap all of them.
    pub fn find<'t>(&'t self, text: &'t str) -> impl Iterator<Item = Range<usize>> + 't {
        self.find
            .find_overlapping_iter(text)
            .map(|found| found.range())
    }

    /// The markup `text` spells, as [`Markup::find`] finds it.
    pub fn spelled<'t>(&'t self, text: &'t str) -> impl Iterator<Item = &'t str> {
        self.find(text).map(|found| &text[found])
    }

    /// Whether a spelling starts with `c`.
    #[must_use]
    pub fn starts_with(&self, c: char) -> bool {
        self.starts.contains(&c)
    }

    /// Whether `text`, written right after other text, can be a part of a spelling that the
    /// other text starts, without the white space around it and in capitals or not.
    #[must_use]
    pub fn continued_by(&self, text: &str) -> bool {
        let text = text.trim().as_bytes();
        let same = |rest: &[u8]| {
            let len = rest.len().min(text.len());
            rest[..len].eq_ignore_ascii_case(&text[..len])
        };
        let within = |spelling: &str| {
            let mut rests = spelling.char_indices().skip(1);
            rests.any(|(at, _)| same(&spelling.as_bytes()[at..]))
        };
        !text.is_empty() && self.tokens.iter().any(|token| within(&token.text))
    }

    /// Where to break `text`, in order, so that it spells none of the markup.
    #[must_use]
    pub fn breaks(&self, text: &str) -> Vec<usize> {
        let mut breaks = BTreeSet::new();
        for found in self.find.find_overlapping_iter(text) {
            let inside = found.start() + 1..found.end();
            if breaks.range(inside).next().is_none() {
                breaks.insert(found.start() + word_end(&text[found.range()]));
            }
        }
        breaks.into_iter().collect()
    }
}

/// Where to break a token's spelling so that its halves split into the tokens the whole would
/// if it were text: at the end of its last word. Most vocabularies split a text into words
/// before they split those into tokens, and end a word where a letter meets punctuation. A
/// spelling with no such place is broken after its first character.
fn word_end(text: &str) -> usize {
    let after = |(at, c): (usize, char)| at + c.len_utf8();
    text.char_indices()
        .rfind(|(_, c)| c.is_alphabetic())
        .map(after)
        .filter(|end| *end < text.len())
        .or_else(|| text.char_indices().next().map(after))
        .unwrap_or(0)
}

impl Vocab<'_> {
    /// The vocabulary's special tokens, but for any whose text is not UTF-8, which no `str`
    /// spells.
    #[must_use]
    pub fn special_tokens(&self) -> Vec<SpecialToken> {
        const CONTROL: sys::llama_token_attr = sys::llama_token_attr_LLAMA_TOKEN_ATTR_CONTROL
            | sys::llama_token_attr_LLAMA_TOKEN_ATTR_UNKNOWN;
        const ADDED: sys::llama_token_attr = sys::llama_token_attr_LLAMA_TOKEN_ATTR_USER_DEFINED;
        (0..self.n_tokens())
            .map(Token)
            .filter_map(|token| {
                let attr = self.attr(token);
                if attr & (CONTROL | ADDED) == 0 {
                    return None;
                }
                Some(SpecialToken {
                    token,
                    text: self.text(token).filter(|text| !text.is_empty())?,
                    added: attr & CONTROL == 0,
                    ends: self.is_eog(token),
                })
            })
            .collect()
    }

    /// Splits `text` into tokens, with every special token in it read as itself, as if `mark`
    /// were not there: `text` holds that character only to break a spelling in it.
    ///
    /// # Errors
    ///
    /// When the vocabulary does not read `mark` as tokens of its own, so that leaving them out
    /// would change the text.
    pub fn tokenize_broken(&self, text: &str, mark: char) -> Result<Vec<Token>> {
        let tokens = self.tokenize(text, false, true)?;
        let mut mark_bytes = [0; 4];
        let mark_bytes = mark.encode_utf8(&mut mark_bytes).as_bytes();
        let mut kept = Vec::with_capacity(tokens.len());
        let mut left_out = 0;
        // The last tokens, while they spell the start of `mark`, and how much of it.
        let (mut held, mut spelled) = (Vec::new(), 0);
        for token in tokens {
            let piece = self.token_to_piece(token, true);
            let continues =
                |spelled: usize| !piece.is_empty() && mark_bytes[spelled..].starts_with(&piece);
            if !continues(spelled) {
                // They spell another character that starts with the same bytes.
                kept.append(&mut held);
                spelled = 0;
            }
            if !continues(spelled) {
                kept.push(token);
                continue;
            }
            held.push(token);
            spelled += piece.len();
            if spelled == mark_bytes.len() {
                left_out += 1;
                held.clear();
                spelled = 0;
            }
        }
        kept.append(&mut held);
        ensure!(left_out == text.matches(mark).count(), BrokenSpellingSnafu);
        Ok(kept)
    }
}
