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

use std::collections::HashMap;

use snafu::{OptionExt, ensure};
use tantivy::query_grammar::{
    Delimiter, Occur, UserInputAst, UserInputLeaf, UserInputLiteral, parse_query,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer, TokenStream};

use super::{InvalidAnalyzerSnafu, Result, UnsupportedSnafu};

#[derive(Clone, Copy)]
pub(super) enum Leaf {
    All,
    Term(usize),
    Phrase(usize),
}

/// Whether a row matches before or after phrase positions are loaded.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Match {
    No,
    Maybe,
    Yes,
}

impl Match {
    fn negate(self) -> Self {
        match self {
            Self::No => Self::Yes,
            Self::Maybe => Self::Maybe,
            Self::Yes => Self::No,
        }
    }
}

pub(super) enum Expr {
    Leaf(Leaf),
    Clause(Vec<(Occur, Self)>),
    /// Multiplies the score of a matching child, as Tantivy's `BoostQuery` does.
    Boost(Box<Self>, f32),
}

impl Expr {
    pub(super) fn matches(&self, matched: &impl Fn(Leaf) -> Match) -> Match {
        match self {
            Self::Leaf(leaf) => matched(*leaf),
            Self::Boost(child, _) => child.matches(matched),
            Self::Clause(children) => {
                let mut required = Match::Yes;
                let mut optional = None;
                let mut has_must = false;
                for (occur, expr) in children {
                    let child = expr.matches(matched);
                    match occur {
                        Occur::Must => {
                            has_must = true;
                            required = required.min(child);
                        }
                        Occur::Should => {
                            optional = Some(optional.unwrap_or(Match::No).max(child));
                        }
                        Occur::MustNot => required = required.min(child.negate()),
                    }
                }
                if has_must {
                    required
                } else {
                    required.min(optional.unwrap_or(Match::Yes))
                }
            }
        }
    }

    /// Score the positive children that match in their entirety.
    pub(super) fn score(
        &self,
        matched: &impl Fn(Leaf) -> Match,
        score: &impl Fn(Leaf) -> Result<f32>,
    ) -> Result<f32> {
        match self {
            Self::Leaf(leaf) => score(*leaf),
            Self::Boost(child, boost) => Ok(child.score(matched, score)? * boost),
            Self::Clause(children) => children
                .iter()
                .filter(|(occur, expr)| {
                    *occur != Occur::MustNot && expr.matches(matched) == Match::Yes
                })
                .try_fold(0.0, |sum, (_, expr)| Ok(sum + expr.score(matched, score)?)),
        }
    }
}

pub(super) struct Phrase {
    /// Query-relative offsets, with the first token at zero.
    pub(super) terms: Vec<(usize, u64)>,
    /// Total position distance allowed across the phrase (`"a b"~N`).
    pub(super) slop: u32,
}

pub(super) struct Plan {
    pub(super) expr: Expr,
    pub(super) terms: Vec<String>,
    pub(super) phrases: Vec<Phrase>,
}

impl Plan {
    pub(super) fn matches_without_terms(&self) -> bool {
        self.expr.matches(&|leaf| match leaf {
            Leaf::All => Match::Yes,
            _ => Match::No,
        }) == Match::Yes
    }
}

pub(super) fn plan(query: &str, column: &str, analyzer: &mut TextAnalyzer) -> Result<Option<Plan>> {
    // Match the Tantivy-backed `text_search`: input that the grammar rejects,
    // such as an unbalanced quote, is searched as optional bare words.
    let ast = parse_query(query).unwrap_or_else(|_| bag_of_words(query));
    let mut builder = Planner {
        column,
        analyzer,
        term_ids: HashMap::new(),
        terms: Vec::new(),
        phrases: Vec::new(),
    };
    let Some(expr) = builder.expr(ast)? else {
        return Ok(None);
    };
    Ok(Some(Plan {
        expr,
        terms: builder.terms,
        phrases: builder.phrases,
    }))
}

struct Planner<'a> {
    column: &'a str,
    analyzer: &'a mut TextAnalyzer,
    term_ids: HashMap<String, usize>,
    terms: Vec<String>,
    phrases: Vec<Phrase>,
}

impl Planner<'_> {
    fn expr(&mut self, ast: UserInputAst) -> Result<Option<Expr>> {
        match ast {
            UserInputAst::Clause(children) => {
                let mut planned = Vec::with_capacity(children.len());
                for (occur, child) in children {
                    if let Some(expr) = self.expr(child)? {
                        planned.push((occur.unwrap_or(Occur::Should), expr));
                    }
                }
                Ok((!planned.is_empty()).then_some(Expr::Clause(planned)))
            }
            UserInputAst::Leaf(leaf) => self.leaf(*leaf),
            UserInputAst::Boost(child, boost) => {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "Tantivy narrows parsed boosts to its f32 score type the same way"
                )]
                let boost = boost.into_inner() as f32;
                Ok(self
                    .expr(*child)?
                    .map(|expr| Expr::Boost(Box::new(expr), boost)))
            }
        }
    }

    fn leaf(&mut self, leaf: UserInputLeaf) -> Result<Option<Expr>> {
        let literal = match leaf {
            UserInputLeaf::Literal(literal) => literal,
            UserInputLeaf::All => return Ok(Some(Expr::Leaf(Leaf::All))),
            _ => {
                return UnsupportedSnafu {
                    syntax: "non-text field predicates",
                }
                .fail();
            }
        };
        ensure!(
            literal
                .field_name
                .as_deref()
                .is_none_or(|name| name == self.column),
            UnsupportedSnafu {
                syntax: "references to other columns"
            }
        );
        ensure!(
            !literal.prefix,
            UnsupportedSnafu {
                syntax: "prefix searches"
            }
        );

        let mut stream = self.analyzer.token_stream(&literal.phrase);
        let mut tokens = Vec::new();
        let mut first = None;
        while stream.advance() {
            let token = stream.token();
            let term = self.term_ids.entry(token.text.clone()).or_insert_with(|| {
                let id = self.terms.len();
                self.terms.push(token.text.clone());
                id
            });
            let position = token.position as u64;
            let offset = position
                .checked_sub(*first.get_or_insert(position))
                .context(InvalidAnalyzerSnafu)?;
            ensure!(
                tokens.last().is_none_or(|&(_, last)| last < offset),
                InvalidAnalyzerSnafu
            );
            tokens.push((*term, offset));
        }
        match tokens.as_slice() {
            [] => Ok(None),
            [(term, _)] => Ok(Some(Expr::Leaf(Leaf::Term(*term)))),
            _ => {
                let id = self.phrases.len();
                self.phrases.push(Phrase {
                    terms: tokens,
                    slop: literal.slop,
                });
                Ok(Some(Expr::Leaf(Leaf::Phrase(id))))
            }
        }
    }
}

/// Split the raw query into lowercase words, each an optional clause.
fn bag_of_words(query: &str) -> UserInputAst {
    let mut words = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .build();
    let mut stream = words.token_stream(query);
    let mut clauses = Vec::new();
    while stream.advance() {
        let literal = UserInputLiteral {
            field_name: None,
            phrase: stream.token().text.clone(),
            delimiter: Delimiter::None,
            slop: 0,
            prefix: false,
        };
        clauses.push((
            Some(Occur::Should),
            UserInputAst::Leaf(Box::new(UserInputLeaf::Literal(literal))),
        ));
    }
    UserInputAst::Clause(clauses)
}
