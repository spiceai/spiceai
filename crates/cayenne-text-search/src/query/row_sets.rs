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

//! [`Expr::matches`] for every row of a file at once, with set operations on Roaring
//! bitmaps of the query's leaf rows.
//!
//! A row matches surely (`yes`) or possibly (`possible`, a superset of `yes`) before phrase
//! positions are read. Only rows in `possible` and not in `yes` need positions. A query
//! without phrases has `yes == possible`, kept as one set.

use std::borrow::Cow;
use std::cell::OnceCell;

use roaring::RoaringBitmap;
use tantivy::query_grammar::Occur;

use super::plan::{Expr, Leaf, Plan};

/// The live rows of a file's query terms and expansions.
pub(super) trait LeafRows {
    /// The live rows with `term`; empty when the file has no listing for it.
    fn term_rows(&self, term: usize) -> &RoaringBitmap;
    /// The live rows with any term of expansion `id`.
    fn expansion_rows(&self, id: usize) -> &RoaringBitmap;
}

/// Every row an evaluation can return: the live rows of a file, or only those in `filter`
/// when every match is known to be in it. It is built only when an expression needs it: for
/// a match-all leaf in the result, or to remove a negated clause from it.
pub(super) struct Universe<'a> {
    row_count: u64,
    deleted: &'a [u64],
    filter: Option<&'a RoaringBitmap>,
    rows: OnceCell<RoaringBitmap>,
}

impl<'a> Universe<'a> {
    /// The live rows of a file with `row_count` physical rows and the `deleted` rows, in
    /// increasing order. With `filter`, only the rows in `filter`, which must be live.
    pub(super) fn new(
        row_count: u64,
        deleted: &'a [u64],
        filter: Option<&'a RoaringBitmap>,
    ) -> Self {
        Self {
            row_count,
            deleted,
            filter,
            rows: OnceCell::new(),
        }
    }

    pub(super) fn filter(&self) -> Option<&'a RoaringBitmap> {
        self.filter
    }

    fn rows(&self) -> &RoaringBitmap {
        self.rows.get_or_init(|| {
            if let Some(filter) = self.filter {
                return filter.clone();
            }
            let mut rows = RoaringBitmap::new();
            // The run format limits a file to `u32` row numbers.
            if let Some(last) = self
                .row_count
                .checked_sub(1)
                .and_then(|last| u32::try_from(last).ok())
            {
                rows.insert_range(0..=last);
            }
            for &row in self.deleted {
                if let Ok(row) = u32::try_from(row) {
                    rows.remove(row);
                }
            }
            rows
        })
    }
}

/// A set of rows, where `All` stands for the [`Universe`] without building it.
#[derive(Clone)]
pub(super) enum RowSet<'a> {
    All,
    Rows(Cow<'a, RoaringBitmap>),
}

impl<'a> RowSet<'a> {
    fn empty() -> Self {
        Self::Rows(Cow::Owned(RoaringBitmap::new()))
    }

    fn of(rows: &'a RoaringBitmap) -> Self {
        Self::Rows(Cow::Borrowed(rows))
    }

    /// The rows, building the universe only for `All`.
    pub(super) fn into_rows(self, universe: &'a Universe<'_>) -> Cow<'a, RoaringBitmap> {
        match self {
            Self::All => Cow::Borrowed(universe.rows()),
            Self::Rows(rows) => match universe.filter() {
                Some(filter) => Cow::Owned(and(rows, Cow::Borrowed(filter))),
                None => rows,
            },
        }
    }

    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::All, set) | (set, Self::All) => set,
            (Self::Rows(left), Self::Rows(right)) => Self::Rows(Cow::Owned(and(left, right))),
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::All, _) | (_, Self::All) => Self::All,
            (Self::Rows(left), Self::Rows(right)) => Self::Rows(Cow::Owned(or(left, right))),
        }
    }

    fn and_not(self, other: Self, universe: &'a Universe<'_>) -> Self {
        match (self, other) {
            (_, Self::All) => Self::empty(),
            (Self::All, Self::Rows(right)) => {
                Self::Rows(Cow::Owned(and_not(Cow::Borrowed(universe.rows()), &right)))
            }
            (Self::Rows(left), Self::Rows(right)) => Self::Rows(Cow::Owned(and_not(left, &right))),
        }
    }
}

// Each operation reuses an owned operand, and allocates only when both are borrowed.
fn and(left: Cow<'_, RoaringBitmap>, right: Cow<'_, RoaringBitmap>) -> RoaringBitmap {
    match (left, right) {
        (Cow::Owned(mut left), right) => {
            left &= &*right;
            left
        }
        (left, Cow::Owned(mut right)) => {
            right &= &*left;
            right
        }
        (Cow::Borrowed(left), Cow::Borrowed(right)) => left & right,
    }
}

fn or(left: Cow<'_, RoaringBitmap>, right: Cow<'_, RoaringBitmap>) -> RoaringBitmap {
    match (left, right) {
        (Cow::Owned(mut left), right) => {
            left |= &*right;
            left
        }
        (left, Cow::Owned(mut right)) => {
            right |= &*left;
            right
        }
        (Cow::Borrowed(left), Cow::Borrowed(right)) => left | right,
    }
}

fn and_not(left: Cow<'_, RoaringBitmap>, right: &RoaringBitmap) -> RoaringBitmap {
    match left {
        Cow::Owned(mut left) => {
            left -= right;
            left
        }
        Cow::Borrowed(left) => left - right,
    }
}

/// The rows an expression matches before positions are read.
pub(super) enum Matched<'a> {
    /// The rows are decided without positions.
    Sure(RowSet<'a>),
    /// Rows in `yes` match whatever the positions; rows in `possible` (a superset) can match.
    Unsure {
        yes: RowSet<'a>,
        possible: RowSet<'a>,
    },
}

impl<'a> Matched<'a> {
    /// (`yes`, `possible`).
    pub(super) fn into_parts(self) -> (RowSet<'a>, RowSet<'a>) {
        match self {
            Self::Sure(rows) => (rows.clone(), rows),
            Self::Unsure { yes, possible } => (yes, possible),
        }
    }

    /// Combine with `op` applied to `yes` and to `possible` alike (AND, OR).
    fn zip(self, other: Self, op: impl Fn(RowSet<'a>, RowSet<'a>) -> RowSet<'a>) -> Self {
        match (self, other) {
            (Self::Sure(left), Self::Sure(right)) => Self::Sure(op(left, right)),
            (left, right) => {
                let (left_yes, left_possible) = left.into_parts();
                let (right_yes, right_possible) = right.into_parts();
                Self::Unsure {
                    yes: op(left_yes, right_yes),
                    possible: op(left_possible, right_possible),
                }
            }
        }
    }

    /// Remove the rows that `negated` matches. A row surely remains only where `negated`
    /// cannot match, and possibly remains unless `negated` surely matches.
    fn and_not(self, negated: Self, universe: &'a Universe<'_>) -> Self {
        match (self, negated) {
            (Self::Sure(left), Self::Sure(right)) => Self::Sure(left.and_not(right, universe)),
            (left, right) => {
                let (left_yes, left_possible) = left.into_parts();
                let (right_yes, right_possible) = right.into_parts();
                Self::Unsure {
                    yes: left_yes.and_not(right_possible, universe),
                    possible: left_possible.and_not(right_yes, universe),
                }
            }
        }
    }
}

/// [`Expr::matches`] over every row of `universe`: a term or expansion leaf matches surely
/// on its rows, and a phrase possibly wherever all its terms (and, for a prefix phrase, one
/// of its expansions) occur. Must clauses intersect; Should clauses unite and count only
/// without a Must clause; `MustNot` clauses remove.
pub(super) fn evaluate<'a>(
    expr: &Expr,
    plan: &Plan,
    leaves: &'a impl LeafRows,
    universe: &'a Universe<'_>,
) -> Matched<'a> {
    let all_terms = |terms: &[(usize, u64)]| {
        terms.iter().fold(RowSet::All, |rows, &(term, _)| {
            rows.and(RowSet::of(leaves.term_rows(term)))
        })
    };
    match expr {
        Expr::Leaf(Leaf::All) => Matched::Sure(RowSet::All),
        Expr::Leaf(Leaf::Term(term)) => Matched::Sure(RowSet::of(leaves.term_rows(*term))),
        Expr::Leaf(Leaf::Expansion(id)) => Matched::Sure(RowSet::of(leaves.expansion_rows(*id))),
        Expr::Leaf(Leaf::Phrase(id)) => Matched::Unsure {
            yes: RowSet::empty(),
            possible: all_terms(&plan.phrases[*id].terms),
        },
        Expr::Leaf(Leaf::PrefixPhrase(id)) => {
            let prefix = &plan.prefix_phrases[*id];
            Matched::Unsure {
                yes: RowSet::empty(),
                possible: all_terms(&prefix.terms)
                    .and(RowSet::of(leaves.expansion_rows(prefix.suffixes))),
            }
        }
        Expr::Boost(child, _) => evaluate(child, plan, leaves, universe),
        Expr::Clause(children) => {
            let mut required = Matched::Sure(RowSet::All);
            let mut optional: Option<Matched<'a>> = None;
            let mut has_must = false;
            for (occur, child) in children {
                let child = evaluate(child, plan, leaves, universe);
                match occur {
                    Occur::Must => {
                        has_must = true;
                        required = required.zip(child, RowSet::and);
                    }
                    Occur::Should => {
                        optional = Some(match optional {
                            Some(optional) => optional.zip(child, RowSet::or),
                            None => child,
                        });
                    }
                    Occur::MustNot => required = required.and_not(child, universe),
                }
            }
            match optional {
                Some(optional) if !has_must => required.zip(optional, RowSet::and),
                _ => required,
            }
        }
    }
}

/// Fuse a final binary operation with its count. A driver may have
/// restricted the other posting list to blocks intersecting that driver.
/// Only an intersection containing the driver is complete in that case.
pub(super) fn binary_count<'a>(
    expr: &Expr,
    leaves: &'a impl LeafRows,
    universe: &Universe<'_>,
) -> Option<u64> {
    let Expr::Clause(children) = expr else {
        return None;
    };
    let [(a, Expr::Leaf(left)), (b, Expr::Leaf(right))] = children.as_slice() else {
        return None;
    };
    let rows = |leaf: &Leaf| -> Option<&'a RoaringBitmap> {
        match leaf {
            Leaf::Term(id) => Some(leaves.term_rows(*id)),
            Leaf::Expansion(id) => Some(leaves.expansion_rows(*id)),
            _ => None,
        }
    };
    let left = rows(left)?;
    let right = rows(right)?;
    match (a, b) {
        (Occur::Should, Occur::Should) if universe.filter().is_none() => {
            Some(left.union_len(right))
        }
        (Occur::Must, Occur::Must)
            if universe
                .filter()
                .is_none_or(|filter| filter == left || filter == right) =>
        {
            Some(left.intersection_len(right))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use roaring::RoaringBitmap;
    use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer};

    use super::{LeafRows, Universe, evaluate};
    use crate::query::plan::{Leaf, Match, Plan, plan};

    const ROWS: u64 = 300;
    const DELETED: [u64; 4] = [3, 64, 65, 299];

    /// Leaf rows chosen by a fixed pseudo-random rule, so terms overlap in many ways.
    struct Fixture {
        terms: Vec<RoaringBitmap>,
        expansions: Vec<RoaringBitmap>,
    }

    impl LeafRows for Fixture {
        fn term_rows(&self, term: usize) -> &RoaringBitmap {
            &self.terms[term]
        }

        fn expansion_rows(&self, id: usize) -> &RoaringBitmap {
            &self.expansions[id]
        }
    }

    fn has(term: &str, row: u64) -> bool {
        // FNV-1a over the term and row: about one row in three has a given term.
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        for byte in term.bytes().chain(row.to_le_bytes()) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        hash.is_multiple_of(3) && !DELETED.contains(&row)
    }

    fn fixture(plan: &Plan) -> Fixture {
        let rows = |term: &str| {
            (0..ROWS)
                .filter(|&row| has(term, row))
                .map(|row| u32::try_from(row).expect("row"))
                .collect::<RoaringBitmap>()
        };
        let terms = plan.terms.iter().map(|term| rows(term)).collect::<Vec<_>>();
        let expansions = plan
            .expansions
            .iter()
            .map(|expansion| {
                expansion
                    .terms
                    .iter()
                    .fold(RoaringBitmap::new(), |union, &term| union | &terms[term])
            })
            .collect();
        Fixture { terms, expansions }
    }

    fn planned(query: &str) -> Plan {
        let mut analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(LowerCaser)
            .build();
        let mut plan = plan(query, "body", true, &mut analyzer)
            .expect("plan")
            .expect("nonempty plan");
        // Every expansion selects the same three dictionary terms.
        let selected = vec![
            ["alpha", "beta", "gamma"]
                .into_iter()
                .map(str::to_owned)
                .collect::<BTreeSet<_>>();
            plan.expansions.len()
        ];
        plan.expand(selected);
        plan
    }

    /// The live rows where the row-by-row evaluation gives at least `level`.
    fn per_row(plan: &Plan, fixture: &Fixture, level: Match) -> RoaringBitmap {
        (0..ROWS)
            .filter(|row| !DELETED.contains(row))
            .filter(|&row| {
                let row32 = u32::try_from(row).expect("row");
                let term = |term: usize| fixture.terms[term].contains(row32);
                let matched = plan.expr.matches(&|leaf| match leaf {
                    Leaf::All => Match::Yes,
                    Leaf::Term(id) if term(id) => Match::Yes,
                    Leaf::Expansion(id) if fixture.expansions[id].contains(row32) => Match::Yes,
                    Leaf::Phrase(id) if plan.phrases[id].terms.iter().all(|&(id, _)| term(id)) => {
                        Match::Maybe
                    }
                    Leaf::PrefixPhrase(id)
                        if plan.prefix_phrases[id]
                            .terms
                            .iter()
                            .all(|&(id, _)| term(id))
                            && fixture.expansions[plan.prefix_phrases[id].suffixes]
                                .contains(row32) =>
                    {
                        Match::Maybe
                    }
                    _ => Match::No,
                });
                matched >= level
            })
            .map(|row| u32::try_from(row).expect("row"))
            .collect()
    }

    #[test]
    fn set_matching_equals_row_by_row_matching() {
        for query in [
            "red",
            "red blue",
            "+red +blue",
            "+red +blue -green",
            "red AND (blue OR green)",
            "-red",
            "-red -blue",
            "* -red",
            "*",
            "+red blue",
            "(red -blue) OR (green -alpha)",
            "body:/a.*/",
            "+body:/a.*/ -red",
            "red OR body:/a.*/",
            "body:[alpha TO beta] AND NOT blue",
            "body: IN [alpha gamma] green",
            "\"red blue\"",
            "\"red blue\" green",
            "+\"red blue\" -green",
            "-\"red blue\"",
            "+red -\"blue green\"",
            "(\"red blue\" OR green) AND -alpha",
            "\"red al\"*",
            "+\"red al\"* -\"green blue\"",
            "red^2 +(blue^0.5 OR -green)",
        ] {
            let plan = planned(query);
            let fixture = fixture(&plan);
            let universe = Universe::new(ROWS, &DELETED, None);
            let (yes, possible) = evaluate(&plan.expr, &plan, &fixture, &universe).into_parts();
            assert_eq!(
                *yes.into_rows(&universe),
                per_row(&plan, &fixture, Match::Yes),
                "yes: {query}"
            );
            assert_eq!(
                *possible.into_rows(&universe),
                per_row(&plan, &fixture, Match::Maybe),
                "possible: {query}"
            );
        }
    }
}
