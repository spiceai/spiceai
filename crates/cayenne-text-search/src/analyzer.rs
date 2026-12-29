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

//! Analyzers used for both indexing and querying text.

use std::str::CharIndices;

use tantivy::tokenizer::{
    Language, LowerCaser, RemoveLongFilter, SimpleTokenizer, Stemmer, TextAnalyzer, Token,
    TokenStream, Tokenizer,
};

/// The rules for turning text into searchable terms.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum Analyzer {
    /// Tantivy's English stemmer and built-in token length limit.
    #[default]
    English,
    /// Lowercase Unicode alphanumeric tokens without stemming.
    Standard,
    /// Lowercase ASCII alphanumeric tokens without stemming.
    Ascii,
}

impl Analyzer {
    /// The name of the analyzer.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::English => "english",
            Self::Standard => "standard",
            Self::Ascii => "ascii",
        }
    }

    /// Resolve a built-in analyzer by name.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::English, Self::Standard, Self::Ascii]
            .into_iter()
            .find(|analyzer| analyzer.name() == name)
    }

    /// Build the tokenization pipeline used for documents and search terms.
    #[must_use]
    pub fn build(self) -> TextAnalyzer {
        match self {
            Self::English => TextAnalyzer::builder(SimpleTokenizer::default())
                .filter(RemoveLongFilter::limit(40))
                .filter(LowerCaser)
                .filter(Stemmer::new(Language::English))
                .build(),
            Self::Standard => TextAnalyzer::builder(SimpleTokenizer::default())
                .filter(LowerCaser)
                .build(),
            Self::Ascii => TextAnalyzer::from(AsciiTokenizer::default()),
        }
    }
}

#[derive(Clone, Default)]
struct AsciiTokenizer {
    token: Token,
}

impl Tokenizer for AsciiTokenizer {
    type TokenStream<'a> = AsciiTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.token.reset();
        AsciiTokenStream {
            input: text.char_indices(),
            text_len: text.len(),
            token: &mut self.token,
        }
    }
}

struct AsciiTokenStream<'a> {
    input: CharIndices<'a>,
    text_len: usize,
    token: &'a mut Token,
}

impl TokenStream for AsciiTokenStream<'_> {
    fn advance(&mut self) -> bool {
        let Some((start, first)) = self
            .input
            .by_ref()
            .find_map(|(offset, ch)| ascii_lowercase(ch).map(|lower| (offset, lower)))
        else {
            return false;
        };

        self.token.offset_from = start;
        self.token.offset_to = self.text_len;
        self.token.position = self.token.position.wrapping_add(1);
        self.token.text.clear();
        self.token.text.push(first);
        for (offset, ch) in self.input.by_ref() {
            let Some(lower) = ascii_lowercase(ch) else {
                self.token.offset_to = offset;
                break;
            };
            self.token.text.push(lower);
        }
        true
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

fn ascii_lowercase(ch: char) -> Option<char> {
    // DuckDB lowercases these two non-ASCII code points to ASCII before Searchbench splits.
    match ch {
        'İ' => Some('i'),
        'K' => Some('k'),
        ch if ch.is_ascii_alphanumeric() => Some(ch.to_ascii_lowercase()),
        _ => None,
    }
}
