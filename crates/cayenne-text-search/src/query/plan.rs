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

use std::collections::{BTreeSet, HashMap};
use std::ops::{Bound, ControlFlow};

use snafu::{OptionExt, ensure};
use tantivy::query_grammar::{
    Delimiter, Occur, UserInputAst, UserInputBound, UserInputLeaf, UserInputLiteral, parse_query,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer, TokenStream};
use tantivy_fst::{Automaton, Regex};

use super::{InvalidAnalyzerSnafu, Result, UnsupportedSnafu};

/// Tantivy's default limit on the dictionary terms a phrase prefix expands to.
const MAX_PREFIX_EXPANSIONS: usize = 50;

#[derive(Clone, Copy)]
pub(super) enum Leaf {
    All,
    Term(usize),
    Phrase(usize),
    /// Any term of a dictionary expansion. Like Tantivy's range, set and regex
    /// queries, a match scores a constant 1.
    Expansion(usize),
    PrefixPhrase(usize),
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

    /// Term ids such that every matching row contains at least one of them, chosen to have
    /// few postings by `postings` (a term's posting count), or `None` when a row can match
    /// with none of the query's terms (match-all, or only excluded clauses). An empty cover
    /// means that no row matches.
    pub(super) fn cover(
        &self,
        plan: &Plan,
        postings: &impl Fn(usize) -> usize,
    ) -> Option<Vec<usize>> {
        let rarest = |terms: &[(usize, u64)]| {
            terms
                .iter()
                .map(|&(term, _)| term)
                .min_by_key(|&term| postings(term))
        };
        match self {
            Self::Leaf(Leaf::Term(term)) => Some(vec![*term]),
            Self::Leaf(Leaf::Phrase(id)) => rarest(&plan.phrases[*id].terms).map(|term| vec![term]),
            Self::Leaf(Leaf::PrefixPhrase(id)) => {
                let prefix = &plan.prefix_phrases[*id];
                match rarest(&prefix.terms) {
                    Some(term) => Some(vec![term]),
                    None => Some(plan.expansions[prefix.suffixes].terms.clone()),
                }
            }
            Self::Leaf(Leaf::Expansion(id)) => Some(plan.expansions[*id].terms.clone()),
            Self::Leaf(Leaf::All) => None,
            Self::Boost(child, _) => child.cover(plan, postings),
            Self::Clause(children) => {
                let size = |terms: &Vec<usize>| -> usize {
                    terms.iter().map(|&term| postings(term)).sum()
                };
                let musts: Vec<Vec<usize>> = children
                    .iter()
                    .filter(|(occur, _)| *occur == Occur::Must)
                    .filter_map(|(_, expr)| expr.cover(plan, postings))
                    .collect();
                if let Some(best) = musts.into_iter().min_by_key(size) {
                    // Every Must child matches: any one's cover covers the clause.
                    return Some(best);
                }
                if children.iter().any(|(occur, _)| *occur == Occur::Must) {
                    return None;
                }
                // At least one Should child matches: the union of their covers.
                let mut union = Vec::new();
                let mut any = false;
                for (occur, expr) in children {
                    if *occur == Occur::Should {
                        any = true;
                        union.extend(expr.cover(plan, postings)?);
                    }
                }
                if !any {
                    return None;
                }
                union.sort_unstable();
                union.dedup();
                Some(union)
            }
        }
    }

    fn has_scoring_term(&self) -> bool {
        match self {
            Self::Leaf(Leaf::Term(_)) => true,
            Self::Leaf(_) => false,
            Self::Boost(child, _) => child.has_scoring_term(),
            Self::Clause(children) => children
                .iter()
                .any(|(occur, expr)| *occur != Occur::MustNot && expr.has_scoring_term()),
        }
    }

    /// Whether no boost is negative or NaN, so a clause's score grows with each
    /// of its matching children's scores.
    fn boosts_nonnegative(&self) -> bool {
        match self {
            Self::Leaf(_) => true,
            Self::Boost(child, boost) => *boost >= 0.0 && child.boosts_nonnegative(),
            Self::Clause(children) => children.iter().all(|(_, expr)| expr.boosts_nonnegative()),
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

/// A (lower, upper) byte range of dictionary terms.
type TermRange<'a> = (Bound<&'a [u8]>, Bound<Vec<u8>>);

/// Selects dictionary terms. Bounds and elements are already analyzed.
pub(super) enum Pattern {
    Range {
        lower: Bound<String>,
        upper: Bound<String>,
    },
    Set(Vec<String>),
    /// Every matching term starts with `prefix`, the regex's literal prefix.
    Regex {
        regex: Regex,
        prefix: Vec<u8>,
    },
    /// The first `MAX_PREFIX_EXPANSIONS` terms that start with the prefix.
    Prefix(String),
}

impl Pattern {
    /// The term ranges this pattern reads, as (lower, upper) byte bounds.
    fn ranges(&self) -> Vec<TermRange<'_>> {
        fn bound(bound: &Bound<String>) -> Bound<&[u8]> {
            bound.as_ref().map(String::as_bytes)
        }
        match self {
            Self::Range { lower, upper } => {
                vec![(bound(lower), bound(upper).map(<[u8]>::to_vec))]
            }
            Self::Set(elements) => elements
                .iter()
                .map(|element| {
                    let element = element.as_bytes();
                    (Bound::Included(element), Bound::Included(element.to_vec()))
                })
                .collect(),
            Self::Regex { prefix, .. } => vec![prefix_range(prefix)],
            Self::Prefix(prefix) => vec![prefix_range(prefix.as_bytes())],
        }
    }

    /// The dictionary blocks this pattern reads.
    pub(super) fn blocks(&self, index: &crate::DictionaryIndex) -> Vec<std::ops::Range<usize>> {
        self.ranges()
            .iter()
            .map(|(lower, upper)| index.blocks_between(*lower, upper.as_ref().map(Vec::as_slice)))
            .collect()
    }

    /// The terms of a run dictionary that this pattern selects and `keep` accepts, in
    /// order, up to `limit`. Needs the blocks from [`Pattern::blocks`].
    pub(super) fn select_from<B: crate::DictionaryBlocks + ?Sized>(
        &self,
        dictionary: &crate::Dictionary<'_, B>,
        mut keep: impl FnMut(&[crate::PostingList]) -> bool,
        limit: usize,
    ) -> crate::Result<Vec<String>> {
        let mut selected = Vec::new();
        if limit == 0 {
            return Ok(selected);
        }
        let regex = match self {
            Self::Regex { regex, .. } => Some(regex),
            _ => None,
        };
        for (lower, upper) in self.ranges() {
            let mut done = false;
            dictionary.for_each_between(
                lower,
                upper.as_ref().map(Vec::as_slice),
                |term, listings| {
                    if regex.is_none_or(|regex| regex_matches(regex, term)) && keep(listings) {
                        selected.push(term.to_owned());
                    }
                    if selected.len() == limit {
                        done = true;
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                },
            )?;
            if done {
                break;
            }
        }
        Ok(selected)
    }

    /// The most terms this pattern may expand to across all dictionaries.
    pub(super) fn limit(&self) -> usize {
        match self {
            Self::Prefix(_) => MAX_PREFIX_EXPANSIONS,
            _ => usize::MAX,
        }
    }
}

// The bytes between `prefix` and the next string that does not start with it.
fn prefix_range(prefix: &[u8]) -> (Bound<&[u8]>, Bound<Vec<u8>>) {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return (Bound::Included(prefix), Bound::Excluded(end));
        }
    }
    (Bound::Included(prefix), Bound::Unbounded)
}

// The bytes every term that `regex` matches starts with: follow the automaton while exactly
// one next byte can lead to a match and the term so far is not a match itself.
fn literal_prefix(regex: &Regex) -> Vec<u8> {
    const MAX_PREFIX: usize = 256;
    let mut prefix = Vec::new();
    let mut state = regex.start();
    while prefix.len() < MAX_PREFIX && !regex.is_match(&state) {
        let mut only = None;
        for byte in 0..=u8::MAX {
            let next = regex.accept(&state, byte);
            if regex.can_match(&next) {
                if only.is_some() {
                    return prefix;
                }
                only = Some((byte, next));
            }
        }
        let Some((byte, next)) = only else {
            return prefix;
        };
        prefix.push(byte);
        state = next;
    }
    prefix
}

// Tantivy runs the regex automaton over the whole term, so it is anchored.
fn regex_matches(regex: &Regex, term: &str) -> bool {
    let mut state = regex.start();
    for &byte in term.as_bytes() {
        state = regex.accept(&state, byte);
        if !regex.can_match(&state) {
            return false;
        }
    }
    regex.is_match(&state)
}

pub(super) struct Expansion {
    pub(super) pattern: Pattern,
    /// Term ids that the pattern selects, set by [`Plan::expand`].
    pub(super) terms: Vec<usize>,
}

/// A phrase whose last token is a prefix (`"big bad wo"*`).
pub(super) struct PrefixPhrase {
    /// The exact phrase before the prefix, offsets relative to its first token.
    pub(super) terms: Vec<(usize, u64)>,
    /// Offset of the prefix token from the first phrase token.
    pub(super) suffix_offset: u64,
    /// The [`Pattern::Prefix`] expansion of the last token.
    pub(super) suffixes: usize,
}

pub(super) struct Plan {
    pub(super) expr: Expr,
    pub(super) terms: Vec<String>,
    pub(super) phrases: Vec<Phrase>,
    pub(super) expansions: Vec<Expansion>,
    pub(super) prefix_phrases: Vec<PrefixPhrase>,
    term_ids: HashMap<String, usize>,
}

impl Plan {
    pub(super) fn can_prune_lengths(&self) -> bool {
        self.phrases.is_empty()
            && self.prefix_phrases.is_empty()
            && self.expr.boosts_nonnegative()
            && self.expr.has_scoring_term()
    }

    pub(super) fn matches_without_terms(&self) -> bool {
        self.expr.matches(&|leaf| match leaf {
            Leaf::All => Match::Yes,
            _ => Match::No,
        }) == Match::Yes
    }

    /// Per term id, whether matching or scoring reads the term's positions: the terms of
    /// phrases and prefix phrases, and the terms a prefix expands to. Call after
    /// [`Self::expand`].
    pub(super) fn positional_terms(&self) -> Vec<bool> {
        let mut positional = vec![false; self.terms.len()];
        let phrase_terms = self.phrases.iter().flat_map(|phrase| &phrase.terms);
        let prefix_terms = self.prefix_phrases.iter().flat_map(|prefix| &prefix.terms);
        for &(term, _) in phrase_terms.chain(prefix_terms) {
            positional[term] = true;
        }
        for prefix in &self.prefix_phrases {
            for &term in &self.expansions[prefix.suffixes].terms {
                positional[term] = true;
            }
        }
        positional
    }

    /// Per term id, whether the query names the term as a leaf, rather than only as part of a
    /// phrase or an expansion.
    pub(super) fn leaf_terms(&self) -> Vec<bool> {
        fn visit(expr: &Expr, leaves: &mut [bool]) {
            match expr {
                Expr::Leaf(Leaf::Term(term)) => leaves[*term] = true,
                Expr::Leaf(_) => {}
                Expr::Boost(child, _) => visit(child, leaves),
                Expr::Clause(children) => {
                    for (_, child) in children {
                        visit(child, leaves);
                    }
                }
            }
        }
        let mut leaves = vec![false; self.terms.len()];
        visit(&self.expr, &mut leaves);
        leaves
    }

    /// Whether matching needs no positions: the query has no phrase or prefix phrase, so set
    /// operations on its rows decide it.
    pub(super) fn matches_by_rows(&self) -> bool {
        self.phrases.is_empty() && self.prefix_phrases.is_empty()
    }

    /// Resolve each expansion to term ids, given the terms it selected from
    /// every dictionary. `selected` holds one set per expansion.
    pub(super) fn expand(&mut self, selected: Vec<BTreeSet<String>>) {
        for (expansion, terms) in self.expansions.iter_mut().zip(selected) {
            let limit = expansion.pattern.limit();
            expansion.terms = terms
                .iter()
                .take(limit)
                .map(|term| intern(&mut self.term_ids, &mut self.terms, term))
                .collect();
        }
    }
}

/// Plan a query in Tantivy syntax.
///
/// Like the Tantivy-backed `text_search`, a query that Tantivy's grammar or
/// query parser rejects is searched as optional bare words. A clause that
/// names another column is an error instead: filter other columns with SQL.
/// Unless `regexes_allowed`, Tantivy's query parser rejects regexes.
pub(super) fn plan(
    query: &str,
    column: &str,
    regexes_allowed: bool,
    analyzer: &mut TextAnalyzer,
) -> Result<Option<Plan>> {
    let ast = parse_query(query).unwrap_or_else(|_| bag_of_words(query));
    let (expr, planner) = Planner::run(column, regexes_allowed, analyzer, ast)?;
    let (expr, planner) = if planner.tantivy_rejects {
        Planner::run(
            column,
            regexes_allowed,
            planner.analyzer,
            bag_of_words(query),
        )?
    } else {
        (expr, planner)
    };
    Ok(expr.map(|expr| Plan {
        expr,
        terms: planner.plan_terms,
        phrases: planner.phrases,
        expansions: planner.expansions,
        prefix_phrases: planner.prefix_phrases,
        term_ids: planner.term_ids,
    }))
}

struct Planner<'a> {
    column: &'a str,
    regexes_allowed: bool,
    analyzer: &'a mut TextAnalyzer,
    term_ids: HashMap<String, usize>,
    plan_terms: Vec<String>,
    phrases: Vec<Phrase>,
    expansions: Vec<Expansion>,
    prefix_phrases: Vec<PrefixPhrase>,
    /// Tantivy's query parser returns an error for this query.
    tantivy_rejects: bool,
}

impl<'a> Planner<'a> {
    fn run(
        column: &'a str,
        regexes_allowed: bool,
        analyzer: &'a mut TextAnalyzer,
        ast: UserInputAst,
    ) -> Result<(Option<Expr>, Self)> {
        let mut planner = Self {
            column,
            regexes_allowed,
            analyzer,
            term_ids: HashMap::new(),
            plan_terms: Vec::new(),
            phrases: Vec::new(),
            expansions: Vec::new(),
            prefix_phrases: Vec::new(),
            tantivy_rejects: false,
        };
        let expr = planner.expr(ast)?;
        Ok((expr, planner))
    }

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

    /// Record that Tantivy rejects the query, and drop this leaf.
    fn reject(&mut self) -> Option<Expr> {
        self.tantivy_rejects = true;
        None
    }

    /// Check a leaf's field. `None` means Tantivy rejects a leaf with no field.
    fn targets_column(&self, field: Option<&str>) -> Result<Option<()>> {
        match field {
            Some(name) => {
                ensure!(
                    name == self.column,
                    UnsupportedSnafu {
                        syntax: "references to other columns"
                    }
                );
                Ok(Some(()))
            }
            None => Ok(None),
        }
    }

    fn leaf(&mut self, leaf: UserInputLeaf) -> Result<Option<Expr>> {
        match leaf {
            UserInputLeaf::Literal(literal) => self.literal(&literal),
            UserInputLeaf::All => Ok(Some(Expr::Leaf(Leaf::All))),
            // Tantivy supports existence only for fast fields.
            UserInputLeaf::Exists { field } => {
                self.targets_column(Some(&field))?;
                Ok(self.reject())
            }
            UserInputLeaf::Range {
                field,
                lower,
                upper,
            } => {
                if self.targets_column(field.as_deref())?.is_none() {
                    return Ok(self.reject());
                }
                let (Some(lower), Some(upper)) = (self.bound(&lower), self.bound(&upper)) else {
                    return Ok(self.reject());
                };
                if lower == Bound::Unbounded && upper == Bound::Unbounded {
                    return Ok(None);
                }
                Ok(Some(self.expansion(Pattern::Range { lower, upper })))
            }
            UserInputLeaf::Set { field, elements } => {
                if self.targets_column(field.as_deref())?.is_none() {
                    return Ok(self.reject());
                }
                let Some(mut elements) = elements
                    .iter()
                    .map(|element| self.single_token(element))
                    .collect::<Option<Vec<_>>>()
                else {
                    return Ok(self.reject());
                };
                elements.sort_unstable();
                elements.dedup();
                Ok(Some(self.expansion(Pattern::Set(elements))))
            }
            UserInputLeaf::Regex { field, pattern } => {
                if self.targets_column(field.as_deref())?.is_none() || !self.regexes_allowed {
                    return Ok(self.reject());
                }
                match Regex::new(&pattern) {
                    Ok(regex) => {
                        let prefix = literal_prefix(&regex);
                        Ok(Some(self.expansion(Pattern::Regex { regex, prefix })))
                    }
                    Err(_) => Ok(self.reject()),
                }
            }
        }
    }

    fn expansion(&mut self, pattern: Pattern) -> Expr {
        let id = self.expansions.len();
        self.expansions.push(Expansion {
            pattern,
            terms: Vec::new(),
        });
        Expr::Leaf(Leaf::Expansion(id))
    }

    /// A range bound as one analyzed term, or `None` if Tantivy rejects it.
    fn bound(&mut self, bound: &UserInputBound) -> Option<Bound<String>> {
        if bound.term_str() == "*" {
            return Some(Bound::Unbounded);
        }
        let term = self.single_token(bound.term_str())?;
        Some(match bound {
            UserInputBound::Inclusive(_) => Bound::Included(term),
            UserInputBound::Exclusive(_) => Bound::Excluded(term),
            UserInputBound::Unbounded => Bound::Unbounded,
        })
    }

    /// Tantivy requires range bounds and set elements to analyze to one token.
    fn single_token(&mut self, text: &str) -> Option<String> {
        let mut stream = self.analyzer.token_stream(text);
        let mut tokens = Vec::new();
        while stream.advance() {
            tokens.push(stream.token().text.clone());
        }
        let [token] = <[String; 1]>::try_from(tokens).ok()?;
        Some(token)
    }

    fn intern(&mut self, term: &str) -> usize {
        intern(&mut self.term_ids, &mut self.plan_terms, term)
    }

    fn literal(&mut self, literal: &UserInputLiteral) -> Result<Option<Expr>> {
        let field = literal.field_name.as_deref().or(Some(self.column));
        self.targets_column(field)?;

        let analyzed = {
            let mut stream = self.analyzer.token_stream(&literal.phrase);
            let mut analyzed = Vec::new();
            while stream.advance() {
                let token = stream.token();
                analyzed.push((token.text.clone(), token.position as u64));
            }
            analyzed
        };
        let mut tokens = Vec::with_capacity(analyzed.len());
        let mut first = None;
        for (text, position) in analyzed {
            let offset = position
                .checked_sub(*first.get_or_insert(position))
                .context(InvalidAnalyzerSnafu)?;
            ensure!(
                tokens.last().is_none_or(|&(_, last)| last < offset),
                InvalidAnalyzerSnafu
            );
            tokens.push((text, offset));
        }
        if literal.prefix {
            // Tantivy needs at least one exact token before the prefix.
            let Some(((prefix, suffix_offset), phrase)) = tokens.split_last() else {
                return Ok(self.reject());
            };
            if phrase.is_empty() {
                return Ok(self.reject());
            }
            let terms = phrase
                .iter()
                .map(|(text, offset)| (self.intern(text), *offset))
                .collect();
            let suffixes = self.expansions.len();
            self.expansions.push(Expansion {
                pattern: Pattern::Prefix(prefix.clone()),
                terms: Vec::new(),
            });
            let id = self.prefix_phrases.len();
            self.prefix_phrases.push(PrefixPhrase {
                terms,
                suffix_offset: *suffix_offset,
                suffixes,
            });
            return Ok(Some(Expr::Leaf(Leaf::PrefixPhrase(id))));
        }
        let tokens = tokens
            .iter()
            .map(|(text, offset)| (self.intern(text), *offset))
            .collect::<Vec<_>>();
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

fn intern(ids: &mut HashMap<String, usize>, terms: &mut Vec<String>, term: &str) -> usize {
    *ids.entry(term.to_owned()).or_insert_with(|| {
        terms.push(term.to_owned());
        terms.len() - 1
    })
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

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use tantivy_fst::Regex;

    use super::{literal_prefix, prefix_range};

    #[test]
    fn regex_literal_prefixes() {
        let prefix = |pattern: &str| {
            String::from_utf8(literal_prefix(&Regex::new(pattern).expect("regex"))).expect("utf8")
        };
        assert_eq!(prefix("charg.*"), "charg");
        assert_eq!(prefix("conn.*"), "conn");
        assert_eq!(prefix("c.che"), "c");
        assert_eq!(prefix(".*tion"), "");
        assert_eq!(prefix("(error|errors)"), "error");
        assert_eq!(prefix("ab?c"), "a");
        assert_eq!(prefix("abc"), "abc");
    }

    #[test]
    fn prefix_ranges_end_at_the_next_prefix() {
        assert_eq!(
            prefix_range(b"conn"),
            (
                Bound::Included(&b"conn"[..]),
                Bound::Excluded(b"cono".to_vec())
            )
        );
        assert_eq!(
            prefix_range(&[b'a', u8::MAX]),
            (
                Bound::Included(&[b'a', u8::MAX][..]),
                Bound::Excluded(b"b".to_vec())
            )
        );
        assert_eq!(
            prefix_range(b""),
            (Bound::Included(&b""[..]), Bound::Unbounded)
        );
    }
}
