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
use std::sync::OnceLock;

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
    tokens: Vec<SpecialToken>,
    /// Finds every spelling of `tokens` in a text, by its position.
    find: AhoCorasick,
    /// The characters that a spelling starts with.
    starts: BTreeSet<char>,
    /// Every part of each word that a spelling holds after its first character, in lower case.
    parts: OnceLock<HashSet<String>>,
}

impl Markup {
    /// The markup among `special`, for chats whose templates hold or write the texts `templates`.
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
                .filter_map(|token| token.text.chars().next())
                .collect(),
            parts: OnceLock::new(),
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

    /// Whether a spelling holds `word` after its first character, in capitals or not. A word is
    /// what [`words`] finds, or a part of one.
    #[must_use]
    pub fn goes_on_with(&self, word: &str) -> bool {
        let parts = self.parts.get_or_init(|| {
            let rests = self.tokens.iter().map(|token| {
                let rest = token.text.char_indices().nth(1);
                token.text[rest.map_or(token.text.len(), |(at, _)| at)..].to_ascii_lowercase()
            });
            let mut parts = HashSet::new();
            for rest in rests {
                for word in words(&rest) {
                    let word = &rest[word];
                    let starts = word.char_indices().map(|(start, _)| start);
                    parts.extend(starts.flat_map(|start| {
                        let part = &word[start..];
                        part.char_indices()
                            .map(|(at, c)| part[..at + c.len_utf8()].to_string())
                    }));
                }
            }
            parts
        });
        if word.bytes().any(|byte| byte.is_ascii_uppercase()) {
            return parts.contains(&word.to_ascii_lowercase());
        }
        parts.contains(word)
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

/// Where the words of `text` are: its longest stretches of letters, digits and `_`, and each
/// other character but white space by itself.
pub fn words(text: &str) -> impl Iterator<Item = Range<usize>> + '_ {
    let in_word = |c: char| c.is_alphanumeric() || c == '_';
    let mut at = 0;
    std::iter::from_fn(move || {
        let rest = &text[at..];
        let start = at + rest.len() - rest.trim_start().len();
        let first = text[start..].chars().next()?;
        let len = if in_word(first) {
            let word = &text[start..];
            word.find(|c| !in_word(c)).unwrap_or(word.len())
        } else {
            first.len_utf8()
        };
        at = start + len;
        Some(start..at)
    })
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
    /// tokens holds a part of one and text beside it. Where no character is that far apart from
    /// every text, they are from the ones it can have after them in a spelling.
    #[must_use]
    pub fn marks(&self) -> Vec<char> {
        let pieces = (0..self.n_tokens()).map(|token| self.token_to_piece(Token(token), true));
        let pieces: Vec<_> = pieces.filter(|piece| !piece.is_ascii()).collect();
        let special = self.special_tokens();
        let after: BTreeSet<_> = special
            .iter()
            .flat_map(|token| token.text.chars())
            .flat_map(|c| [c, c.to_ascii_lowercase(), c.to_ascii_uppercase()])
            .map(String::from)
            .collect();
        marks(&pieces, &after)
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

/// The characters that a vocabulary of these `pieces` reads byte by byte and never with text
/// beside them, or else never with one of the texts `after` right after them.
///
/// They are of planes to which Unicode assigns no character, so no vocabulary has learned a
/// token for more of them than a byte. It can have one for their last byte and what comes next,
/// as Qwen's has for a character's last byte and the `示` after it.
fn marks(pieces: &[Vec<u8>], after: &BTreeSet<String>) -> Vec<char> {
    /// The first bytes of the characters from U+40000 to U+BFFFF.
    const LEADS: [u8; 2] = [0xF1, 0xF2];
    const MOST: usize = 64;

    let is_read = |byte: &u8| pieces.iter().any(|piece| *piece == [*byte]);
    let leads: Vec<_> = LEADS.into_iter().filter(is_read).collect();
    let others: Vec<_> = (0x80..=0xBF).filter(is_read).collect();
    // Only these can hold a part of one.
    let pieces: Vec<_> = pieces
        .iter()
        .filter(|piece| piece.len() > 1)
        .filter(|piece| piece[0] & 0xC0 == 0x80 || piece.iter().any(|b| LEADS.contains(b)))
        .collect();
    let same = |a: &[u8], b: &[u8]| a.iter().zip(b).all(|(a, b)| a == b);
    let starts_in = |mark: &[u8]| {
        let starts = |piece: &Vec<u8>| (1..piece.len()).any(|at| same(&piece[at..], mark));
        pieces.iter().any(|piece| starts(piece))
    };
    let goes_on = |end: &[u8], after: Option<&BTreeSet<String>>| {
        let rests = pieces.iter().filter_map(|piece| piece.strip_prefix(end));
        // A character's first byte comes next, not one from its middle.
        let starts = |rest: &&[u8]| rest.first().is_some_and(|byte| byte & 0xC0 != 0x80);
        rests.filter(starts).any(|rest| {
            after.is_none_or(|after| after.iter().any(|text| same(rest, text.as_bytes())))
        })
    };
    let apart_from = |after: Option<&BTreeSet<String>>| -> Vec<char> {
        // The last byte decides most often, so the ones that never can are left out first.
        let last = others.iter().filter(|last| !goes_on(&[**last], after));
        let last: Vec<_> = last.copied().collect();
        leads
            .iter()
            .flat_map(|lead| others.iter().map(move |second| [*lead, *second]))
            .flat_map(|[lead, second]| others.iter().map(move |third| [lead, second, *third]))
            .flat_map(|[lead, second, third]| last.iter().map(move |l| [lead, second, third, *l]))
            .filter(|mark| !starts_in(mark) && !(0..4).any(|at| goes_on(&mark[at..], after)))
            .filter_map(|mark| std::str::from_utf8(&mark).ok()?.chars().next())
            .take(MOST)
            .collect()
    };
    let marks = apart_from(None);
    if marks.is_empty() {
        apart_from(Some(after))
    } else {
        marks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A vocabulary with each byte of `bytes` and the tokens `more`.
    fn pieces(bytes: impl IntoIterator<Item = u8>, more: &[&[u8]]) -> Vec<Vec<u8>> {
        let bytes = bytes.into_iter().map(|byte| vec![byte]);
        bytes
            .chain(more.iter().map(|piece| piece.to_vec()))
            .collect()
    }

    #[test]
    fn words_are_what_a_token_is_put_together_from() {
        let words = |text: &'static str| -> Vec<_> { words(text).map(|at| &text[at]).collect() };
        assert_eq!(
            words(" /think|im_end|>  é2. "),
            ["/", "think", "|", "im_end", "|", ">", "é2", "."]
        );
        assert_eq!(words("  "), [""; 0]);
    }

    /// A message can hold any part of a token that the template's own text starts.
    #[test]
    fn a_spelling_goes_on_with_each_part_of_its_words() {
        let token = |text: &str| SpecialToken {
            token: Token(0),
            text: text.to_string(),
            added: false,
            ends: false,
        };
        let tokens = ["<|im_end|>", "[INST]", "<｜User｜>"].map(token).to_vec();
        let markup = Markup::new(tokens, &[]).expect("the markup reads");
        for word in [
            "|", ">", "im_end", "IM_e", "_", "d", "inst", "]", "｜", "use",
        ] {
            assert!(markup.goes_on_with(word), "{word}");
        }
        for word in ["<", "[", "end_", "im_end|", "insta", ""] {
            assert!(!markup.goes_on_with(word), "{word}");
        }
    }

    fn after() -> BTreeSet<String> {
        ["|", ">"].map(String::from).into()
    }

    /// The bytes of `c`, which has four.
    fn bytes(c: char) -> [u8; 4] {
        let mut bytes = [0; 4];
        c.encode_utf8(&mut bytes);
        bytes
    }

    #[test]
    fn a_mark_is_read_byte_by_byte() {
        let first = |pieces: &[Vec<u8>]| marks(pieces, &after()).first().copied();
        assert_eq!(first(&pieces(0x80..=0xF4, &[])), Some('\u{40000}'));
        // StarCoder's has no 0xF1, and one could lack another of the bytes.
        let without = |missing: u8| pieces((0x80..=0xF4).filter(|b| *b != missing), &[]);
        assert_eq!(first(&without(0xF1)), Some('\u{80000}'));
        assert_eq!(first(&without(0x80)), Some('\u{41041}'));
        assert_eq!(marks(&pieces(0x80..=0xF0, &[]), &after()), []);
    }

    /// No token holds the end of a mark and what comes after it, or text and a mark's start.
    #[test]
    fn a_mark_is_apart_from_the_text_beside_it() {
        let all = |more: &[&[u8]]| marks(&pieces(0x80..=0xF4, more), &after());
        // A character's last byte and the next character. The last two bytes of a character are
        // no reason not to end in the first of them.
        let kept = all(&[&[0x80, 0xE7, 0xA4], &[0x81, b'a'], &[0xB8, 0x82]]);
        assert_eq!(kept.first(), Some(&'\u{40002}'));
        assert!(
            kept.iter()
                .all(|mark| !matches!(bytes(*mark)[3], 0x80 | 0x81))
        );
        assert!(kept.iter().any(|mark| bytes(*mark)[3] == 0xB8));
        // The last two bytes of one, and the first ones of many.
        let kept = all(&[&[0x80, 0x82, b'x']]);
        assert!(!kept.contains(&'\u{40002}') && kept.contains(&'\u{40003}'));
        let kept = all(&[&[b' ', 0xF1]]);
        assert_eq!(kept.first(), Some(&'\u{80000}'));
        let kept = all(&[&[b' ', 0xF1, 0x80]]);
        assert_eq!(kept.first(), Some(&'\u{41000}'));
    }

    /// A vocabulary can have a token for every last byte and some character after it. Then the
    /// marks are those that no token holds beside a spelling's characters.
    #[test]
    fn a_mark_is_at_least_apart_from_a_spelling() {
        let mut more: Vec<_> = (0x80..=0xBF).map(|last| vec![last, 0xE4]).collect();
        more.extend((0x80..0xBF).map(|last| vec![last, b'|']));
        let more: Vec<_> = more.iter().map(Vec::as_slice).collect();
        let kept = marks(&pieces(0x80..=0xF4, &more), &after());
        assert_eq!(kept.len(), 64);
        assert!(kept.iter().all(|mark| bytes(*mark)[3] == 0xBF), "{kept:?}");
    }
}
