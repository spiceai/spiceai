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

use std::collections::{BTreeSet, HashSet};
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
        // DeepSeek writes its bars as `｜`.
        let written_as_markup =
            text.starts_with("<|") || text.ends_with("|>") || text.starts_with("<｜");
        !self.added || written_as_markup || templates.iter().any(|template| template.contains(text))
    }
}

/// The special tokens that are a chat's markup: the control tokens, and the added tokens that
/// its templates write or that are written as markup is.
#[derive(Debug, Clone)]
pub struct Markup {
    tokens: Vec<Spelling>,
    /// Finds every spelling of `tokens` in a text, by its position.
    find: AhoCorasick,
    /// The characters that a spelling starts with.
    starts: BTreeSet<char>,
}

#[derive(Debug, Clone)]
struct Spelling {
    token: SpecialToken,
    /// Where in the token's text a template ends a text of its own that starts it, to go on with
    /// a value.
    joints: Vec<usize>,
}

impl Markup {
    /// The markup among `special`, for chats rendered with `templates`.
    pub fn new(special: Vec<SpecialToken>, templates: &[&str]) -> Result<Self> {
        let longest = special.iter().map(|token| token.text.len()).max();
        let before_values = before_values(templates, longest.unwrap_or_default());
        let spelling = |token: SpecialToken| Spelling {
            joints: token
                .text
                .char_indices()
                .map(|(at, _)| at)
                .filter(|at| before_values.contains(&token.text[..*at]))
                .collect(),
            token,
        };
        let markup = special
            .into_iter()
            .filter(|token| token.is_markup(templates));
        Self::of(markup.map(spelling).collect())
    }

    /// The part of this markup that `keep` returns true for.
    pub fn only(&self, keep: impl Fn(&SpecialToken) -> bool) -> Result<Self> {
        Self::of(
            self.tokens
                .iter()
                .filter(|spelling| keep(&spelling.token))
                .cloned()
                .collect(),
        )
    }

    fn of(tokens: Vec<Spelling>) -> Result<Self> {
        let find = AhoCorasick::new(tokens.iter().map(|spelling| &spelling.token.text));
        Ok(Self {
            find: find.context(SpecialTokensSnafu)?,
            starts: tokens
                .iter()
                .filter_map(|spelling| spelling.token.text.chars().next())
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

    /// Whether `text` can be a part of a spelling that a template starts right before it, without
    /// the white space around it and in capitals or not.
    #[must_use]
    pub fn continued_by(&self, text: &str) -> bool {
        let text = text.trim().as_bytes();
        let goes_on = |spelling: &Spelling| {
            spelling.joints.iter().any(|joint| {
                let rest = &spelling.token.text.as_bytes()[*joint..];
                let len = rest.len().min(text.len());
                rest[..len].eq_ignore_ascii_case(&text[..len])
            })
        };
        !text.is_empty() && self.tokens.iter().any(goes_on)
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

/// The texts, of up to `longest` bytes, that `templates` write right before a value: each ends
/// where a quote ends a string, as `<` does in `'<' + name + '>'`, before a `%` or `{` of a string
/// that is formatted, or before a `{{`, whose `-` takes out the white space before it.
fn before_values<'t>(templates: &[&'t str], longest: usize) -> HashSet<&'t str> {
    let mut texts = HashSet::new();
    for template in templates {
        for (at, c) in template.char_indices() {
            if !matches!(c, '\'' | '"' | '%' | '{') {
                continue;
            }
            let written = &template[..at];
            for written in [written, written.trim_end()] {
                let starts = written.char_indices().rev().map(|(start, _)| start);
                let starts = starts.take_while(|start| written.len() - start <= longest);
                texts.extend(starts.map(|start| &written[start..]));
            }
        }
    }
    texts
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

    /// Up to 64 characters that can break a special token's spelling
    /// ([`Vocab::tokenize_broken`]): the vocabulary reads each byte of them, and none of its
    /// tokens holds a part of one beside the text it breaks. They are of planes to which Unicode
    /// assigns no character, so a vocabulary has no token for more of them than a byte. It can
    /// have one for their last byte and what comes next, as Qwen's has for a character's last
    /// byte and the `示` after it.
    #[must_use]
    pub fn marks(&self) -> Vec<char> {
        const MOST: usize = 64;
        let pieces = (0..self.n_tokens()).map(|token| self.token_to_piece(Token(token), true));
        let pieces: Vec<_> = pieces.filter(|piece| !piece.is_ascii()).collect();
        let reads = |byte: u8| pieces.iter().any(|piece| *piece == [byte]);
        // A spelling goes on after its break, as itself or in the other case.
        let special = self.special_tokens();
        let after: HashSet<char> = special
            .iter()
            .flat_map(|token| token.text.chars())
            .flat_map(|c| [c, c.to_ascii_lowercase(), c.to_ascii_uppercase()])
            .collect();
        let after: Vec<String> = after.into_iter().map(String::from).collect();
        let pieces: Vec<_> = pieces
            .iter()
            .filter(|piece| piece.len() > 1)
            .filter(|piece| piece[0] & 0xC0 == 0x80 || piece.iter().any(|b| LEADS.contains(b)))
            .collect();
        let parted = |mark: &[u8]| !pieces.iter().any(|piece| straddles(piece, mark, &after));
        let read: Vec<u8> = (0x80..=0xBF).filter(|byte| reads(*byte)).collect();
        // The last byte decides most often, so the ones that never can are left out first.
        let last: Vec<u8> = read
            .iter()
            .copied()
            .filter(|byte| parted(&[*byte]))
            .collect();
        let leads = LEADS.into_iter().filter(|lead| reads(*lead));
        leads
            .flat_map(|lead| read.iter().map(move |second| [lead, *second]))
            .flat_map(|[lead, second]| read.iter().map(move |third| [lead, second, *third]))
            .flat_map(|[lead, second, third]| last.iter().map(move |l| [lead, second, third, *l]))
            .filter(|mark| parted(mark))
            .filter_map(|mark| std::str::from_utf8(&mark).ok()?.chars().next())
            .take(MOST)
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

/// The first bytes of the characters from U+40000 to U+BFFFF, which Unicode does not assign.
const LEADS: [u8; 2] = [0xF1, 0xF2];

/// Whether `piece` holds the end of some text and the start of `mark`, or the end of `mark` and
/// the start of one of the characters `after`.
fn straddles(piece: &[u8], mark: &[u8], after: &[String]) -> bool {
    let agree = |a: &[u8], b: &[u8]| a.iter().zip(b).all(|(a, b)| a == b);
    let starts_before = (1..piece.len()).any(|at| agree(&piece[at..], mark));
    let ends_after = (0..mark.len()).any(|at| {
        let rest = piece.strip_prefix(&mark[at..]).unwrap_or_default();
        !rest.is_empty() && after.iter().any(|c| agree(rest, c.as_bytes()))
    });
    starts_before || ends_after
}
