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

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::num::NonZeroU64;

use cayenne_text_search::query::{
    Error, FileVisibility, Hit, RunHeaderCache, RunObject, SearchRequest, Snapshot,
    TextSearchConfig, matches, search,
};
use cayenne_text_search::{Header, IndexedFile, IndexedRow, Token, encode_run};
use object_store::{
    ObjectStore, ObjectStoreExt, local::LocalFileSystem, memory::InMemory, path::Path,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, StopWordFilter, TextAnalyzer, TokenStream};

// A fresh cache per search: tests reuse run paths with different bytes.
fn headers() -> RunHeaderCache {
    RunHeaderCache::new(NonZeroU64::new(1 << 20).expect("nonzero cache size"))
}

fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(StopWordFilter::remove(vec!["the".to_owned()]))
        .build()
}

fn build_run(files: &[(&str, &[&str])]) -> Vec<u8> {
    let mut pipeline = analyzer();
    let analyzed = files
        .iter()
        .map(|(_, rows)| {
            rows.iter()
                .map(|text| {
                    let mut stream = pipeline.token_stream(text);
                    let mut output = Vec::new();
                    while stream.advance() {
                        let token = stream.token();
                        output.push((token.text.clone(), token.position as u64));
                    }
                    output
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let tokens = analyzed
        .iter()
        .map(|rows| {
            rows.iter()
                .map(|terms| {
                    terms
                        .iter()
                        .map(|(term, position)| Token {
                            term,
                            position: *position,
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let rows = files
        .iter()
        .zip(&tokens)
        .map(|((_, texts), tokens)| {
            texts
                .iter()
                .zip(tokens)
                .map(|(text, tokens)| IndexedRow {
                    byte_len: text.len() as u64,
                    tokens,
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let files = files
        .iter()
        .zip(&rows)
        .map(|((name, _), rows)| IndexedFile { name, rows })
        .collect::<Vec<_>>();
    encode_run(&files).expect("encode index").bytes
}

async fn upload(store: &dyn ObjectStore, name: &str, bytes: Vec<u8>) -> RunObject {
    let path = Path::from(name);
    let size_bytes = bytes.len() as u64;
    store.put(&path, bytes.into()).await.expect("upload run");
    RunObject { path, size_bytes }
}

async fn execute(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    query: &str,
    limit: usize,
) -> Vec<Hit> {
    let request = SearchRequest::new(query, "body", limit);
    search(
        store,
        &headers(),
        runs,
        snapshot,
        &mut analyzer(),
        &request,
        &TextSearchConfig::default(),
    )
    .await
    .expect("execute query")
}

async fn execute_with_regexes(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    query: &str,
    limit: usize,
) -> Vec<Hit> {
    let mut request = SearchRequest::new(query, "body", limit);
    request.allow_regexes();
    search(
        store,
        &headers(),
        runs,
        snapshot,
        &mut analyzer(),
        &request,
        &TextSearchConfig::default(),
    )
    .await
    .expect("execute query")
}

fn addresses(hits: &[Hit]) -> Vec<(&str, u64)> {
    let mut addresses = hits
        .iter()
        .map(|hit| (hit.file.as_str(), hit.row))
        .collect::<Vec<_>>();
    addresses.sort_unstable();
    addresses
}

#[tokio::test]
async fn query_matches_snapshot() {
    const DELETED_ROW: usize = 3;
    let root = tempfile::tempdir().expect("create file store directory");
    let a = [
        "Connection timeout",
        "timeout connection",
        "connection retry timeout",
        "connection timeout",
        "",
        "timeout timeout",
    ];
    let b = ["timeout retry connection", "connection", "retry"];
    let runs = {
        let store = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
        let first = upload(
            &store,
            "first",
            build_run(&[("a", &a), ("retired", &["connection timeout"])]),
        )
        .await;
        let second = upload(&store, "second", build_run(&[("a", &a), ("b", &b)])).await;
        [first, second]
    };
    let store = LocalFileSystem::new_with_prefix(root.path()).expect("reopen file store");
    let files = BTreeMap::from([
        (
            "a".to_owned(),
            FileVisibility {
                row_count: 6,
                deleted_rows: &[DELETED_ROW as u64],
            },
        ),
        (
            "b".to_owned(),
            FileVisibility {
                row_count: 3,
                deleted_rows: &[],
            },
        ),
    ]);

    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: a
            .iter()
            .chain(&b)
            .map(|text| text.len() as u64)
            .sum::<u64>()
            - a[DELETED_ROW].len() as u64,
    };
    let mut matches_by_query = String::new();
    for query in [
        "connection AND timeout",
        "connection timeout",
        "body:\"connection timeout\"",
        "\"timeout timeout\"",
        "connection AND NOT retry",
        "(connection AND retry) OR \"timeout timeout\"",
        "NOT timeout",
        "*",
        "missing",
        "\"connection timeout\"~1",
        "\"connection timeout\"~2",
        "\"timeout connection\"~1",
        "timeout^2",
        "\"connection retry\"^3 OR timeout",
    ] {
        let hits = execute(&store, &runs, &snapshot, query, 100).await;
        // `matches` returns the same rows unscored, in file and row order, when the header
        // cache is empty and when it already holds the headers.
        let cache = headers();
        for cached in [false, true] {
            let request = SearchRequest::new(query, "body", usize::MAX);
            let rows = matches(
                &store,
                &cache,
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &TextSearchConfig::default(),
            )
            .await
            .expect("match query");
            let rows: Vec<(&str, u64)> = rows
                .iter()
                .map(|row| (row.file.as_str(), row.row))
                .collect();
            assert_eq!(rows, addresses(&hits), "{query:?}, cached header: {cached}");
        }
        writeln!(matches_by_query, "{query:?} => {:?}", addresses(&hits))
            .expect("format matching row addresses");
    }
    // The snapshot was seeded from Tantivy's matches over the live rows,
    // using +connection -retry and * -timeout for the two NOT cases.
    insta::with_settings!({
        description => "Expected addresses from an independent in-memory Tantivy index of the live fixture rows"
    }, {
        insta::assert_snapshot!("query_matches", matches_by_query);
    });
}

#[tokio::test]
async fn byte_normalized_bm25_ranks_visible_rows_and_breaks_ties_by_address() {
    let store = InMemory::new();
    let first = upload(
        &store,
        "first",
        build_run(&[("b", &["red red", "blue", "red red"])]),
    )
    .await;
    let second = upload(
        &store,
        "second",
        build_run(&[("a", &["red red", "red filler", "red"])]),
    )
    .await;
    let files = BTreeMap::from([
        (
            "a".to_owned(),
            FileVisibility {
                row_count: 3,
                deleted_rows: &[],
            },
        ),
        (
            "b".to_owned(),
            FileVisibility {
                row_count: 3,
                deleted_rows: &[2],
            },
        ),
    ]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 31,
    };
    let runs = [first, second];
    let hits = execute(&store, &runs, &snapshot, "red", 3).await;
    assert_eq!(
        hits.iter()
            .map(|hit| (hit.file.as_str(), hit.row))
            .collect::<Vec<_>>(),
        [("a", 0), ("b", 0), ("a", 2)],
    );
    let idf = (1.0_f32 + (5.0 - 4.0 + 0.5) / (4.0 + 0.5)).ln();
    for (hit, frequency, bytes) in [
        (&hits[0], 2.0, 7.0),
        (&hits[1], 2.0, 7.0),
        (&hits[2], 1.0, 3.0),
    ] {
        let expected =
            idf * 2.2 * frequency / (frequency + 1.2 * (0.25 + 0.75 * bytes / (31.0 / 5.0)));
        assert!(
            (hit.score - expected).abs() < 0.000_001,
            "{hit:?}, expected {expected}"
        );
    }
    let top = execute(&store, &runs, &snapshot, "red", 1).await;
    assert_eq!(
        top,
        [Hit {
            file: "a".to_owned(),
            row: 0,
            score: hits[0].score
        }]
    );
}

#[tokio::test]
async fn skips_phrase_positions_for_rows_eliminated_by_required_terms() {
    let store = InMemory::new();
    let mut bytes = build_run(&[("a", &["red red blue", "red red"])]);
    let header = Header::decode(&bytes, bytes.len() as u64).expect("decode fixture header");
    let red = header
        .terms
        .iter()
        .find(|entry| entry.term == "red")
        .expect("red postings");
    let posting_start = usize::try_from(red.listings[0].bytes.start).expect("fixture offset");
    let bad_start = u64::from_le_bytes(
        bytes[posting_start + 40..posting_start + 48]
            .try_into()
            .expect("row 1 positions offset"),
    );
    let bad_start = usize::try_from(bad_start).expect("fixture offset");
    bytes[bad_start + 8..bad_start + 16].copy_from_slice(&0_u64.to_le_bytes());
    let runs = [upload(&store, "run", bytes).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 2,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 19,
    };
    assert_eq!(
        addresses(&execute(&store, &runs, &snapshot, "\"red red\" AND blue", 5).await),
        [("a", 0)],
    );
    let request = SearchRequest::new("\"red red\"", "body", 5);
    assert!(matches!(
        search(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &TextSearchConfig::default()
        )
        .await,
        Err(Error::Format {
            source: cayenne_text_search::Error::InvalidRun {
                reason: "positions out of order"
            }
        }),
    ));
}

#[tokio::test]
async fn missing_coverage_returns_an_error() {
    let store = InMemory::new();
    let files = BTreeMap::from([(
        "missing".to_owned(),
        FileVisibility {
            row_count: 1,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 3,
    };
    let request = SearchRequest::new("red", "body", 1);
    assert!(matches!(
        search(
            &store,
            &headers(),
            &[],
            &snapshot,
            &mut analyzer(),
            &request,
            &TextSearchConfig::default()
        )
        .await,
        Err(Error::InvalidSnapshot {
            reason: "at least one live file has no index run"
        }),
    ));
}

#[tokio::test]
async fn truncated_file_run_disagrees_with_published_size() {
    let root = tempfile::tempdir().expect("create file store directory");
    let store = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let mut bytes = build_run(&[("a", &["red"])]);
    let published_size = bytes.len() as u64;
    bytes.truncate(bytes.len() - 1);
    let mut run = upload(&store, "truncated", bytes).await;
    run.size_bytes = published_size;
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 1,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 3,
    };
    let request = SearchRequest::new("red", "body", 1);
    assert!(matches!(
        search(&store, &headers(), &[run], &snapshot, &mut analyzer(), &request, &TextSearchConfig::default()).await,
        Err(Error::ObjectSize { path, expected, actual })
            if path == Path::from("truncated") && expected == published_size && actual == published_size - 1
    ));
}

#[tokio::test]
async fn malformed_fetched_row_length_returns_format_error() {
    let store = InMemory::new();
    let mut bytes = build_run(&[("a", &["red"])]);
    let length_start = bytes.len() - size_of::<u64>();
    bytes[length_start..].fill(0);
    let run = upload(&store, "bad-length", bytes).await;
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 1,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 3,
    };
    let request = SearchRequest::new("red", "body", 1);
    assert!(matches!(
        search(
            &store,
            &headers(),
            &[run],
            &snapshot,
            &mut analyzer(),
            &request,
            &TextSearchConfig::default()
        )
        .await,
        Err(Error::Format {
            source: cayenne_text_search::Error::InvalidRun {
                reason: "zero-length field with a matching term"
            }
        })
    ));
}

#[tokio::test]
async fn top_hits_include_later_batches_and_preserve_tie_order() {
    let root = tempfile::tempdir().expect("create file store directory");
    let store = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let mut rows = vec!["red"; 300];
    rows[299] = "red red";
    let runs = [upload(&store, "run", build_run(&[("a", &rows)])).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 300,
            deleted_rows: &[0],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 901,
    };
    let hits = execute(&store, &runs, &snapshot, "red", 2).await;
    assert_eq!(hits.iter().map(|hit| hit.row).collect::<Vec<_>>(), [299, 1]);
}

#[path = "query/read_store.rs"]
mod read_store;

#[tokio::test]
async fn maxscore_keeps_exact_top_k_and_skips_file_length_reads() {
    let root = tempfile::tempdir().expect("create file store directory");
    let store = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let filler = "red redacted redacted redacted";
    let mut early = vec![filler; 130];
    early[..4].fill("red blue");
    let mut late = vec![filler; 273];
    late[200..202].fill("red blue red blue");
    late[202] = "red blue";
    let uniform = vec![filler; 130];

    let mut sections = BTreeMap::new();
    let mut runs = Vec::new();
    for (file, rows) in [("a", &early), ("b", &late), ("c", &uniform)] {
        let bytes = build_run(&[(file, rows)]);
        let header = Header::decode(&bytes, bytes.len() as u64).expect("decode fixture header");
        sections.insert(Path::from(file), header.files[0].row_lengths.clone());
        runs.push(upload(&store, file, bytes).await);
    }
    let store = read_store::ReadStore::new(store, sections);
    let files = BTreeMap::from([
        (
            "a".to_owned(),
            FileVisibility {
                row_count: early.len() as u64,
                deleted_rows: &[0],
            },
        ),
        (
            "b".to_owned(),
            FileVisibility {
                row_count: late.len() as u64,
                deleted_rows: &[201],
            },
        ),
        (
            "c".to_owned(),
            FileVisibility {
                row_count: uniform.len() as u64,
                deleted_rows: &[],
            },
        ),
    ]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: early
            .iter()
            .chain(&late)
            .chain(&uniform)
            .map(|row| row.len() as u64)
            .sum::<u64>()
            - (early[0].len() + late[201].len()) as u64,
    };
    let max_hits = early.len() + late.len() + uniform.len();
    for query in [
        "red blue",
        "red AND blue",
        "(red OR blue) AND NOT redacted",
        "red",
        "NOT redacted",
        "*",
        "\"red blue\"",
    ] {
        let exhaustive = execute(&store, &runs, &snapshot, query, max_hits).await;
        let exhaustive_bytes = store.take_length_bytes();
        assert!(exhaustive.len() >= 3, "non-vacuous top-k case {query}");
        let limited = execute(&store, &runs, &snapshot, query, 3).await;
        let limited_bytes = store.take_length_bytes();
        assert_eq!(limited, exhaustive[..3], "{query}");
        if query == "red blue" {
            assert_eq!(
                limited
                    .iter()
                    .map(|hit| (hit.file.as_str(), hit.row))
                    .collect::<Vec<_>>(),
                [("b", 200), ("a", 1), ("a", 2)]
            );
            assert_eq!(exhaustive_bytes, 4_248);
            assert_eq!(limited_bytes, 1_040);
        }
    }
}

#[tokio::test]
async fn sloppy_phrases_match_tantivy_scored_search() {
    let store = InMemory::new();
    let rows = [
        "red fox jumps",
        "red big fox jumps",
        "jumps fox red",
        "red fox big big jumps",
        "red red fox fox jumps jumps",
        "fox red jumps red fox",
        "red the fox jumps",
        "red x x x x x fox jumps",
    ];
    let runs = [upload(&store, "run", build_run(&[("r", &rows)])).await];
    let files = BTreeMap::from([(
        "r".to_owned(),
        FileVisibility {
            row_count: rows.len() as u64,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|text| text.len() as u64).sum(),
    };
    // Expected rows come from Tantivy 0.26.1 `TopDocs` over the same rows and
    // analyzer. Tantivy's match-only path also accepts rows 2 and 5 at `~2`,
    // but its scored path, which `text_search` uses, does not.
    for (query, expected) in [
        ("\"red fox jumps\"~1", &[0, 1, 4, 6][..]),
        ("\"red fox jumps\"~2", &[0, 1, 3, 4, 6]),
        ("\"red fox jumps\"~3", &[0, 1, 3, 4, 5, 6]),
        ("\"red fox jumps\"~4", &[0, 1, 2, 3, 4, 5, 6]),
        ("\"red the fox\"~1", &[0, 1, 3, 4, 5, 6]),
        ("\"red fox\"~5", &[0, 1, 2, 3, 4, 5, 6, 7]),
    ] {
        let hits = execute(&store, &runs, &snapshot, query, 100).await;
        let expected = expected.iter().map(|&row| ("r", row)).collect::<Vec<_>>();
        assert_eq!(addresses(&hits), expected, "{query}");
    }
}

#[tokio::test]
async fn boosts_multiply_the_boosted_clause_score() {
    let store = InMemory::new();
    let rows = ["red fox", "red", "fox fox", "blue"];
    let runs = [upload(&store, "run", build_run(&[("a", &rows)])).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: rows.len() as u64,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|text| text.len() as u64).sum(),
    };
    let scores = |hits: Vec<Hit>| {
        hits.into_iter()
            .map(|hit| (hit.row, hit.score))
            .collect::<BTreeMap<_, _>>()
    };
    let red = scores(execute(&store, &runs, &snapshot, "red", 10).await);
    let fox = scores(execute(&store, &runs, &snapshot, "fox", 10).await);
    let boosted = scores(execute(&store, &runs, &snapshot, "red^2.5 fox", 10).await);
    let nested = scores(execute(&store, &runs, &snapshot, "(red OR fox)^0.5", 10).await);
    assert_eq!(boosted.keys().copied().collect::<Vec<_>>(), [0, 1, 2]);
    for (row, score) in &boosted {
        let expected =
            2.5 * red.get(row).copied().unwrap_or(0.0) + fox.get(row).copied().unwrap_or(0.0);
        assert!(
            (score - expected).abs() < 0.000_001,
            "row {row}: {score} != {expected}"
        );
        let half = f32::midpoint(
            red.get(row).copied().unwrap_or(0.0),
            fox.get(row).copied().unwrap_or(0.0),
        );
        assert!(
            (nested[row] - half).abs() < 0.000_001,
            "row {row}: {} != {half}",
            nested[row]
        );
    }
}

#[tokio::test]
async fn rejected_grammar_falls_back_to_optional_words() {
    let store = InMemory::new();
    let rows = ["billing review", "billing", "review", "other"];
    let runs = [upload(&store, "run", build_run(&[("a", &rows)])).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: rows.len() as u64,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|text| text.len() as u64).sum(),
    };
    // Tantivy's grammar rejects each of these. The Tantivy-backed `text_search`
    // then searches the lowercase words as optional terms.
    for (query, expected) in [
        ("billing\"", &[0, 1][..]),
        ("\"billing REVIEW", &[0, 1, 2]),
        ("billing AND (", &[0, 1]),
        ("NOT", &[]),
        // Tantivy's query parser also rejects these, for the whole query.
        ("\"billing\"*", &[0, 1]),
        ("[billing TO review]", &[0, 1, 2]),
        ("body:* review", &[0, 2]),
    ] {
        let hits = execute(&store, &runs, &snapshot, query, 10).await;
        let expected = expected.iter().map(|&row| ("a", row)).collect::<Vec<_>>();
        assert_eq!(addresses(&hits), expected, "{query}");
    }
}

async fn single_file(
    store: &InMemory,
    rows: &[&str],
) -> (RunObject, BTreeMap<String, FileVisibility<'static>>) {
    let run = upload(store, "run", build_run(&[("a", rows)])).await;
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: rows.len() as u64,
            deleted_rows: &[],
        },
    )]);
    (run, files)
}

#[tokio::test]
async fn term_predicates_and_prefix_phrases_score_like_tantivy() {
    let store = InMemory::new();
    let rows = [
        "red fox jumps",
        "red fox jog red fox",
        "blue fox",
        "red fox",
    ];
    let (run, files) = single_file(&store, &rows).await;
    let runs = [run];
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|text| text.len() as u64).sum(),
    };
    // Rows and scores from Tantivy 0.26.1 `TopDocs` over the same rows, with
    // regexes allowed. Range, set, regex and two-term prefix queries score a
    // constant 1.
    for (query, expected, score) in [
        ("body:[blue TO fox]", &[0, 1, 2, 3][..], 1.0),
        ("body:[blue TO fox]^3", &[0, 1, 2, 3], 3.0),
        ("body: IN [blue jumps]", &[0, 2], 1.0),
        ("body:/j.*/", &[0, 1], 1.0),
        ("\"fox ju\"*", &[0], 1.0),
        ("body:{* TO fox}", &[2], 1.0),
        ("body:>red", &[], 1.0),
    ] {
        let hits = execute_with_regexes(&store, &runs, &snapshot, query, 10).await;
        let expected = expected.iter().map(|&row| ("a", row)).collect::<Vec<_>>();
        assert_eq!(addresses(&hits), expected, "{query}");
        for hit in &hits {
            assert!((hit.score - score).abs() < f32::EPSILON, "{query}: {hit:?}");
        }
    }
    // With three or more terms, Tantivy scores a prefix phrase as the exact
    // phrase before the prefix.
    let prefix = execute(&store, &runs, &snapshot, "\"red fox j\"*", 10).await;
    let phrase = execute(&store, &runs, &snapshot, "\"red fox\"", 10).await;
    assert_eq!(addresses(&prefix), [("a", 0), ("a", 1)]);
    for hit in &prefix {
        let exact = phrase
            .iter()
            .find(|other| other.row == hit.row)
            .expect("exact phrase hit");
        assert!(
            (hit.score - exact.score).abs() < f32::EPSILON,
            "{hit:?} {exact:?}"
        );
    }
}

#[tokio::test]
async fn prefix_expands_to_the_first_fifty_terms() {
    let store = InMemory::new();
    let texts = (0..60)
        .map(|row| format!("pre aa{:02}", 59 - row))
        .chain(std::iter::once("pre ab".to_owned()))
        .collect::<Vec<_>>();
    let rows = texts.iter().map(String::as_str).collect::<Vec<_>>();
    let (run, files) = single_file(&store, &rows).await;
    let runs = [run];
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|text| text.len() as u64).sum(),
    };
    // Tantivy keeps aa00 to aa49, which are rows 10 to 59.
    let expected = (10..60).map(|row| ("a", row)).collect::<Vec<_>>();
    for query in ["\"pre aa\"*", "\"pre a\"*"] {
        let hits = execute(&store, &runs, &snapshot, query, 100).await;
        assert_eq!(addresses(&hits), expected, "{query}");
    }
}

#[tokio::test]
async fn predicates_on_other_columns_are_rejected() {
    let store = InMemory::new();
    let (run, files) = single_file(&store, &["red"]).await;
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 3,
    };
    for query in [
        "title:red",
        "title:[a TO b]",
        "red OR title:/r.*/",
        "title:*",
    ] {
        let request = SearchRequest::new(query, "body", 1);
        assert!(
            matches!(
                search(
                    &store,
                    &headers(),
                    std::slice::from_ref(&run),
                    &snapshot,
                    &mut analyzer(),
                    &request,
                    &TextSearchConfig::default()
                )
                .await,
                Err(Error::Unsupported {
                    syntax: "references to other columns"
                })
            ),
            "{query}"
        );
    }
}

#[tokio::test]
async fn regexes_are_bare_words_unless_allowed() {
    let store = InMemory::new();
    let rows = ["red fox jumps", "blue fox", "j"];
    let (run, files) = single_file(&store, &rows).await;
    let runs = [run];
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|text| text.len() as u64).sum(),
    };
    // By default Tantivy's query parser rejects a regex, so the whole query is
    // searched as the words `body`, `j` and `red`.
    let query = "body:/j.*/ OR red";
    let words = execute(&store, &runs, &snapshot, query, 10).await;
    assert_eq!(addresses(&words), [("a", 0), ("a", 2)]);
    let regex = execute_with_regexes(&store, &runs, &snapshot, query, 10).await;
    assert_eq!(addresses(&regex), [("a", 0), ("a", 2)]);
    let only_regex = execute_with_regexes(&store, &runs, &snapshot, "body:/ju.*/", 10).await;
    assert_eq!(addresses(&only_regex), [("a", 0)]);
    let without_regexes = execute(&store, &runs, &snapshot, "body:/ju.*/", 10).await;
    assert_eq!(addresses(&without_regexes), []);
}
