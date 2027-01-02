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

//! Run every query from Tantivy's own tests through Tantivy and through the
//! Cayenne executor over the same rows, and compare the matching rows.
//!
//! The Tantivy side parses as the Tantivy-backed `text_search` does: strict
//! grammar, lenient parse for pure-negative queries, bag of words for other
//! rejected input, then the `AND NOT` rewrite. Each query runs twice: with
//! regexes disabled on both sides, as in `text_search`, and with them allowed.
//! Scores are not compared because Cayenne normalizes BM25 by UTF-8 bytes, not
//! tokens.
//!
//! Every query that both accept must match the same rows. Cayenne rejects
//! only clauses that name another column; the snapshot lists those queries.
//!
//! Regenerate `differential/data.rs` from a Tantivy source checkout with:
//! `python3 extract_queries.py <tantivy-src> vendor/tantivy-query-grammar > q.json`
//! then `python3 gen_differential_data.py q.json > data.rs`.

#![expect(
    clippy::expect_used,
    reason = "fixture setup reports the operation that failed"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::num::NonZeroU64;

use cayenne_text_search::query::{
    FileVisibility, RunHeaderCache, RunObject, SearchRequest, Snapshot, TextSearchConfig,
    count_matches, matches, search,
};
use cayenne_text_search::{IndexedFile, IndexedRow, Token, encode_run};
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use tantivy::collector::TopDocs;
use tantivy::query::{AllQuery, BooleanQuery, Occur, Query, QueryParser, QueryParserError};
use tantivy::query_grammar::{Delimiter, UserInputAst, UserInputLeaf, UserInputLiteral};
use tantivy::schema::{IndexRecordOption, Schema, TextFieldIndexing, TextOptions};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, StopWordFilter, TextAnalyzer, TokenStream};
use tantivy::{Index, TantivyDocument};

#[path = "differential/data.rs"]
mod data;

fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(StopWordFilter::remove(vec!["the".to_owned()]))
        .build()
}

type Outcome = Result<BTreeSet<u64>, String>;

struct Reference {
    index: Index,
    parser: QueryParser,
}

impl Reference {
    fn new(rows: &[&str], regexes_allowed: bool) -> Self {
        let mut schema = Schema::builder();
        let indexing = TextFieldIndexing::default()
            .set_tokenizer("cayenne")
            .set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let body = schema.add_text_field(
            "body",
            TextOptions::default().set_indexing_options(indexing),
        );
        let index = Index::create_in_ram(schema.build());
        index.tokenizers().register("cayenne", analyzer());
        let mut writer = index
            .writer_with_num_threads(1, 15_000_000)
            .expect("open Tantivy writer");
        for row in rows {
            let mut doc = TantivyDocument::default();
            doc.add_text(body, row);
            writer.add_document(doc).expect("add Tantivy document");
        }
        writer.commit().expect("commit Tantivy index");
        let mut parser = QueryParser::new(index.schema(), vec![body], index.tokenizers().clone());
        if regexes_allowed {
            parser.allow_regexes();
        }
        Self { index, parser }
    }

    fn parse(&self, query: &str) -> Result<Box<dyn Query>, String> {
        let parsed = match self.parser.parse_query(query) {
            Ok(parsed) => parsed,
            Err(QueryParserError::AllButQueryForbidden) => self.parser.parse_query_lenient(query).0,
            Err(_) => self
                .parser
                .build_query_from_user_input_ast(bag_of_words(query))
                .map_err(|error| format!("{error:?}"))?,
        };
        Ok(rewrite_negative_clauses(parsed))
    }

    fn run(&self, query: &str, rows: usize) -> Outcome {
        let query = self.parse(query)?;
        let searcher = self.index.reader().expect("open reader").searcher();
        let hits = searcher
            .search(&query, &TopDocs::with_limit(rows).order_by_score())
            .map_err(|error| format!("search: {error}"))?;
        Ok(hits
            .into_iter()
            .map(|(_, address)| u64::from(address.doc_id))
            .collect())
    }
}

// Same fallback as `parse_query_literal` in the search crate.
fn bag_of_words(query: &str) -> UserInputAst {
    let mut words = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .build();
    let mut stream = words.token_stream(query);
    let mut clauses = Vec::new();
    while stream.advance() {
        clauses.push((
            Some(tantivy::query_grammar::Occur::Should),
            UserInputAst::Leaf(Box::new(UserInputLeaf::Literal(UserInputLiteral {
                field_name: None,
                phrase: stream.token().text.clone(),
                delimiter: Delimiter::None,
                slop: 0,
                prefix: false,
            }))),
        ));
    }
    UserInputAst::Clause(clauses)
}

// Copy of the search crate's `negative_query` rewrite, which is private there.
fn rewrite_negative_clauses(query: Box<dyn Query>) -> Box<dyn Query> {
    rewrite_boolean_query(query.as_ref(), true).unwrap_or(query)
}

fn rewrite_boolean_query(query: &dyn Query, wrap_pure_negative: bool) -> Option<Box<dyn Query>> {
    let boolean = query.as_any().downcast_ref::<BooleanQuery>()?;
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = Vec::with_capacity(boolean.clauses().len());
    for (occur, child) in boolean.clauses() {
        let rewritten =
            rewrite_boolean_query(child.as_ref(), false).unwrap_or_else(|| child.box_clone());
        if *occur == Occur::Must
            && let Some(inner) = rewritten.as_any().downcast_ref::<BooleanQuery>()
            && is_pure_must_not(inner.clauses())
        {
            for (_, negated) in inner.clauses() {
                clauses.push((Occur::MustNot, negated.box_clone()));
            }
            continue;
        }
        let child = match rewritten.as_any().downcast_ref::<BooleanQuery>() {
            Some(inner) if is_pure_must_not(inner.clauses()) => with_all_query(
                inner
                    .clauses()
                    .iter()
                    .map(|(occur, child)| (*occur, child.box_clone()))
                    .collect(),
            ),
            _ => rewritten,
        };
        clauses.push((*occur, child));
    }
    prefer_must_all(&mut clauses);
    if wrap_pure_negative && is_pure_must_not(&clauses) {
        Some(with_all_query(clauses))
    } else {
        Some(Box::new(BooleanQuery::new(clauses)))
    }
}

fn is_all_query(query: &dyn Query) -> bool {
    query.as_any().downcast_ref::<AllQuery>().is_some()
}

fn prefer_must_all(clauses: &mut Vec<(Occur, Box<dyn Query>)>) {
    let should_all = clauses
        .iter()
        .filter(|(occur, query)| *occur == Occur::Should && is_all_query(query.as_ref()))
        .count();
    let has_must = clauses.iter().any(|(occur, _)| *occur == Occur::Must);
    let has_must_not = clauses.iter().any(|(occur, _)| *occur == Occur::MustNot);
    if should_all == 1
        && !has_must
        && has_must_not
        && let Some((occur, _)) = clauses
            .iter_mut()
            .find(|(occur, query)| *occur == Occur::Should && is_all_query(query.as_ref()))
    {
        *occur = Occur::Must;
    }
    if let Some(i) = clauses
        .iter()
        .position(|(occur, query)| *occur == Occur::Must && is_all_query(query.as_ref()))
        && i > 0
    {
        let all = clauses.remove(i);
        clauses.insert(0, all);
    }
}

fn is_pure_must_not(clauses: &[(Occur, Box<dyn Query>)]) -> bool {
    !clauses.is_empty() && clauses.iter().all(|(occur, _)| *occur == Occur::MustNot)
}

fn with_all_query(must_not_clauses: Vec<(Occur, Box<dyn Query>)>) -> Box<dyn Query> {
    let mut clauses = Vec::with_capacity(must_not_clauses.len() + 1);
    clauses.push((Occur::Must, Box::new(AllQuery) as Box<dyn Query>));
    clauses.extend(must_not_clauses);
    Box::new(BooleanQuery::new(clauses))
}

fn encode(rows: &[&str]) -> Vec<u8> {
    let mut pipeline = analyzer();
    let analyzed = rows
        .iter()
        .map(|text| {
            let mut stream = pipeline.token_stream(text);
            let mut tokens = Vec::new();
            while stream.advance() {
                let token = stream.token();
                tokens.push((token.text.clone(), token.position as u64));
            }
            tokens
        })
        .collect::<Vec<_>>();
    let tokens = analyzed
        .iter()
        .map(|row| {
            row.iter()
                .map(|(term, position)| Token {
                    term,
                    position: *position,
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let indexed = rows
        .iter()
        .zip(&tokens)
        .map(|(text, tokens)| IndexedRow {
            byte_len: text.len() as u64,
            tokens,
        })
        .collect::<Vec<_>>();
    encode_run(&[IndexedFile {
        name: "f",
        rows: &indexed,
    }])
    .expect("encode run")
    .bytes
}

/// Optional phrases beside terms, prefix phrases and match-all, under each occur. Matching
/// decides most rows by set operations and checks positions only for the rest, so these
/// check that the sets keep every row that a phrase can match.
const MIXED_QUERIES: &[(&str, &str)] = &[
    (r#""hello happy" tax"#, "mixed"),
    (r#""submit target" title"#, "mixed"),
    (r#""submit target" OR "target button""#, "mixed"),
    (r#"+title ("submit target" foo)"#, "mixed"),
    (r#"+"target submit" +button"#, "mixed"),
    (r#""target submit" -button"#, "mixed"),
    (r#"-"target submit" button"#, "mixed"),
    (r#""target submit"~2 abc"#, "mixed"),
    (r#""target su"* foo"#, "mixed"),
    (r#""tar"* title"#, "mixed"),
    (r#"* "target submit""#, "mixed"),
    (r#"+* -"target submit""#, "mixed"),
    (r#"("target submit" title)^2 foo"#, "mixed"),
];

// Compare every query and return the queries that Cayenne rejects.
async fn compare(regexes_allowed: bool) -> String {
    let rows = data::CORPUS;
    let reference = Reference::new(rows, regexes_allowed);
    let store = InMemory::new();
    let bytes = encode(rows);
    let run = RunObject {
        path: Path::from("run"),
        size_bytes: bytes.len() as u64,
    };
    store
        .put(&run.path, bytes.into())
        .await
        .expect("upload run");
    let files = BTreeMap::from([(
        "f".to_owned(),
        FileVisibility {
            row_count: rows.len() as u64,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|row| row.len() as u64).sum(),
    };
    let runs = [run];

    let mut mismatches = String::new();
    let mut rejected = String::new();
    for &(query, source) in data::QUERIES.iter().chain(MIXED_QUERIES) {
        // Tantivy 0.26.1 fails a debug assertion in `PhraseScorer::seek_danger`
        // for at least one of its own queries. Such queries have no reference.
        let Ok(expected) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reference.run(query, rows.len())
        })) else {
            continue;
        };
        let mut request = SearchRequest::new(query, "body", rows.len());
        if regexes_allowed {
            request.allow_regexes();
        }
        // A fresh cache per query keeps each comparison independent.
        let headers = RunHeaderCache::new(NonZeroU64::new(1 << 20).expect("nonzero cache size"));
        let actual: Outcome = search(
            &store,
            &headers,
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &TextSearchConfig::default(),
        )
        .await
        .map(|hits| hits.into_iter().map(|hit| hit.row).collect())
        .map_err(|error| error.to_string());
        // `matches` (unscored, every row) must find Tantivy's rows too.
        if let (Ok(want), Ok(_)) = (&expected, &actual) {
            let counted = count_matches(
                &store,
                &headers,
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &TextSearchConfig::default(),
            )
            .await
            .expect("count runs where search runs");
            assert_eq!(counted, want.len() as u64, "{query:?} [{source}]");
            let matched: BTreeSet<u64> = matches(
                &store,
                &headers,
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &TextSearchConfig::default(),
            )
            .await
            .expect("matches runs where search runs")
            .into_iter()
            .flat_map(|file| file.rows.into_iter().map(u64::from))
            .collect();
            if &matched != want {
                writeln!(
                    mismatches,
                    "{query:?} [{source}]: matches() only Tantivy {:?}, only Cayenne {:?}",
                    want.difference(&matched).collect::<Vec<_>>(),
                    matched.difference(want).collect::<Vec<_>>()
                )
                .expect("format");
            }
        }
        match (&expected, &actual) {
            (Ok(want), Ok(got)) if want == got => {}
            (Err(_), Err(_)) => {}
            (Ok(_), Err(error)) => {
                // Cayenne rejects only clauses on other columns, by design.
                if !matches!(
                    error.as_str(),
                    "Unsupported full-text query syntax: references to other columns"
                ) {
                    writeln!(
                        mismatches,
                        "{query:?} [{source}]: Cayenne rejects ({error})"
                    )
                    .expect("format");
                }
                writeln!(rejected, "{query:?} => {error}").expect("format");
            }
            (Ok(want), Ok(got)) => writeln!(
                mismatches,
                "{query:?} [{source}]: only Tantivy {:?}, only Cayenne {:?}",
                want.difference(got).collect::<Vec<_>>(),
                got.difference(want).collect::<Vec<_>>()
            )
            .expect("format"),
            (Err(error), Ok(_)) => writeln!(
                mismatches,
                "{query:?} [{source}]: Tantivy rejects ({error}), Cayenne accepts"
            )
            .expect("format"),
        }
    }
    assert!(
        mismatches.is_empty(),
        "Cayenne disagrees with Tantivy (regexes allowed: {regexes_allowed}):\n{mismatches}"
    );
    rejected
}

#[tokio::test]
async fn tantivy_test_queries_match_tantivy() {
    let rejected = compare(false).await;
    // Whether regexes are allowed does not change which columns a query names.
    assert_eq!(compare(true).await, rejected);
    insta::assert_snapshot!("cayenne_rejects", rejected);
}
