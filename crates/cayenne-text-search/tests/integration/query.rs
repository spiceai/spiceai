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
use std::num::{NonZeroU64, NonZeroUsize};

use cayenne_text_search::analyzer::Analyzer;
use cayenne_text_search::query::{
    Error, FileVisibility, FilterError, Hit, RowFilter, RunHeaderCache, RunObject, SearchRequest,
    Snapshot, TextSearchConfig, matches, search,
};
use cayenne_text_search::{Header, IndexedFile, IndexedRow, RunHeader, Token, encode_run};
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::{
    ObjectStore, ObjectStoreExt, local::LocalFileSystem, memory::InMemory, path::Path,
};
use roaring::RoaringBitmap;
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, StopWordFilter, TextAnalyzer, TokenStream};

// A fresh cache per search: tests reuse run paths with different bytes.
fn headers() -> RunHeaderCache {
    RunHeaderCache::new(NonZeroU64::new(1 << 20).expect("nonzero cache size"))
}

/// Reads only a run's header before the sections that a query needs, so that the tests can
/// count the bytes read from those sections. The default first read covers a small run whole.
fn config() -> TextSearchConfig {
    TextSearchConfig {
        index_read_bytes: NonZeroUsize::MIN,
        ..TextSearchConfig::default()
    }
}

fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .filter(StopWordFilter::remove(vec!["the".to_owned()]))
        .build()
}

fn build_run(files: &[(&str, &[&str])]) -> Vec<u8> {
    build_run_with(files, analyzer())
}

fn build_run_with(files: &[(&str, &[&str])], mut pipeline: TextAnalyzer) -> Vec<u8> {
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
        &config(),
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
        &config(),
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
async fn analyzer_rules_apply_to_terms_in_persisted_runs_and_queries() {
    let store = InMemory::new();
    let hashes = "0123456789abcdef".repeat(4);
    let texts = ["ORDERS", "café", "cafe", hashes.as_str()];
    let files = BTreeMap::from([(
        "documents".to_owned(),
        FileVisibility {
            row_count: texts.len() as u64,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: texts.iter().map(|text| text.len() as u64).sum(),
    };
    let headers = headers();
    let config = config();
    for (profile, cases) in [
        (Analyzer::English, [("order", &[0][..]), ("café", &[1])]),
        (Analyzer::Standard, [("orders", &[0][..]), ("order", &[])]),
        (
            Analyzer::Ascii,
            [("caf", &[1][..]), (hashes.as_str(), &[3])],
        ),
    ] {
        let run = upload(
            &store,
            profile.name(),
            build_run_with(&[("documents", &texts)], profile.build()),
        )
        .await;
        let mut pipeline = profile.build();
        for (query, expected) in cases {
            let hits = search(
                &store,
                &headers,
                std::slice::from_ref(&run),
                &snapshot,
                &mut pipeline,
                &SearchRequest::new(query, "Body", texts.len()),
                &config,
            )
            .await
            .expect("query persisted analyzer terms");
            assert_eq!(
                &hits.iter().map(|hit| hit.row).collect::<Vec<_>>(),
                expected,
                "{profile:?} query {query:?}",
            );
        }
    }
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
                &config(),
            )
            .await
            .expect("match query");
            let mut rows: Vec<(&str, u64)> = rows
                .iter()
                .flat_map(|matches| {
                    matches
                        .rows
                        .iter()
                        .map(|row| (matches.file.as_str(), u64::from(row)))
                })
                .collect();
            rows.sort_unstable();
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

/// `count` rows of "red red", with " blue" added to the rows in `blue_rows`.
fn red_rows(count: usize, blue_rows: &[usize]) -> Vec<String> {
    (0..count)
        .map(|row| {
            if blue_rows.contains(&row) {
                "red red blue".to_owned()
            } else {
                "red red".to_owned()
            }
        })
        .collect()
}

/// Reads POSITIONS only when its listing is larger than one byte, so that phrases read
/// only the positions blocks that hold candidates.
fn lazy_positions() -> TextSearchConfig {
    TextSearchConfig {
        eager_positions_bytes: std::num::NonZeroUsize::MIN,
        ..config()
    }
}

async fn match_rows(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    query: &str,
    config: &TextSearchConfig,
) -> Vec<u64> {
    let mut request = SearchRequest::new(query, "body", usize::MAX);
    request.allow_regexes();
    matches(
        store,
        &headers(),
        runs,
        snapshot,
        &mut analyzer(),
        &request,
        config,
    )
    .await
    .expect("match query")
    .into_iter()
    .flat_map(|file| file.rows.into_iter().map(u64::from))
    .collect()
}

/// A run of `rows` in file "a", uploaded as "run" to a file store that counts the bytes
/// read from the section that `section` picks from its header.
async fn counted_run(
    rows: &[String],
    section: impl Fn(&Header<'_>) -> std::ops::Range<u64>,
) -> (tempfile::TempDir, read_store::ReadStore, RunObject) {
    let root = tempfile::tempdir().expect("create file store directory");
    let store = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let rows = rows.iter().map(String::as_str).collect::<Vec<_>>();
    let bytes = build_run(&[("a", &rows)]);
    let header = Header::decode(&bytes, bytes.len() as u64).expect("decode fixture header");
    let sections = BTreeMap::from([(Path::from("run"), section(&header))]);
    let run = upload(&store, "run", bytes).await;
    (root, read_store::ReadStore::new(store, sections), run)
}

fn red_positions(header: &Header<'_>) -> std::ops::Range<u64> {
    header
        .terms
        .iter()
        .find(|entry| entry.term == "red")
        .expect("red postings")
        .listings[0]
        .positions_bytes
        .clone()
}

#[tokio::test]
async fn term_only_queries_read_no_positions() {
    let rows = red_rows(300, &[5, 200]);
    let (_root, store, run) = counted_run(&rows, |header| header.positions_bytes.clone()).await;
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 300,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|row| row.len() as u64).sum(),
    };
    assert_eq!(
        execute(&store, &runs, &snapshot, "red blue", 10)
            .await
            .len(),
        10
    );
    assert_eq!(store.take_length_bytes(), 0, "scored terms");
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "red AND blue", &config()).await,
        [5, 200]
    );
    assert_eq!(store.take_length_bytes(), 0, "matched terms");
    // The counter sees positions when a phrase reads them: the whole slices of "red" and
    // "blue", in the same request as their rows.
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "\"red blue\"", &config()).await,
        [5, 200]
    );
    assert!(store.take_length_bytes() > 0, "phrase");
}

#[tokio::test]
async fn phrases_read_only_the_positions_blocks_with_candidates() {
    let rows = red_rows(300, &[200]);
    let (_root, store, run) = counted_run(&rows, red_positions).await;
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 300,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|row| row.len() as u64).sum(),
    };
    // "red" is at positions 0 and 1 of every row: two one-byte varints per posting. Only
    // row 200 has "blue", so only the second block of 128 postings is read.
    assert_eq!(
        match_rows(
            &store,
            &runs,
            &snapshot,
            "\"red red\" AND blue",
            &lazy_positions()
        )
        .await,
        [200]
    );
    assert_eq!(store.take_length_bytes(), 2 * 128);
    // Read with its rows, the whole slice is read once.
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "\"red red\" AND blue", &config()).await,
        [200]
    );
    assert_eq!(store.take_length_bytes(), 2 * 300);
}

#[tokio::test]
async fn phrases_match_across_a_positions_block_boundary() {
    let store = InMemory::new();
    let mut rows = vec!["red red"; 300];
    // "red" is in every row, so rows 127 and 128 are the last posting of its first block
    // and the first posting of its second block.
    rows[127] = "red blue";
    rows[128] = "red blue";
    let runs = [upload(&store, "run", build_run(&[("a", &rows)])).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 300,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: rows.iter().map(|row| row.len() as u64).sum(),
    };
    for config in [config(), lazy_positions()] {
        assert_eq!(
            match_rows(&store, &runs, &snapshot, "\"red blue\"", &config).await,
            [127, 128]
        );
    }
    let mut hits = execute(&store, &runs, &snapshot, "\"red blue\"", 10)
        .await
        .into_iter()
        .map(|hit| hit.row)
        .collect::<Vec<_>>();
    hits.sort_unstable();
    assert_eq!(hits, [127, 128]);
}

#[tokio::test]
async fn listings_at_posting_block_boundaries_round_trip() {
    for count in [127, 128, 129, 257] {
        let store = InMemory::new();
        // Every third row has the phrase reversed.
        let rows = (0..count)
            .map(|row| if row % 3 == 0 { "fox red" } else { "red fox" })
            .collect::<Vec<_>>();
        let runs = [upload(&store, "run", build_run(&[("a", &rows)])).await];
        let files = BTreeMap::from([(
            "a".to_owned(),
            FileVisibility {
                row_count: count as u64,
                deleted_rows: &[1],
            },
        )]);
        let snapshot = Snapshot {
            files: &files,
            total_field_bytes: 7 * (count as u64 - 1),
        };
        let live = (0..count as u64)
            .filter(|&row| row != 1)
            .collect::<Vec<_>>();
        let phrase = live
            .iter()
            .copied()
            .filter(|row| row % 3 != 0)
            .collect::<Vec<_>>();
        for config in [config(), lazy_positions()] {
            assert_eq!(
                match_rows(&store, &runs, &snapshot, "red", &config).await,
                live,
                "{count}"
            );
            assert_eq!(
                match_rows(&store, &runs, &snapshot, "\"red fox\"", &config).await,
                phrase,
                "{count}"
            );
        }
        assert_eq!(
            execute(&store, &runs, &snapshot, "red", count).await.len(),
            count - 1,
            "{count}"
        );
    }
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
            &config()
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
        search(&store, &headers(), &[run], &snapshot, &mut analyzer(), &request, &config()).await,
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
            &config()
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
        sections.insert(Path::from(file), header.files[0].row_lengths_bytes.clone());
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
        // One file and 128 rows at a time, so the first file sets the threshold for the rest.
        let limited = search(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &SearchRequest::new(query, "body", 3),
            &TextSearchConfig {
                search_batch_size: NonZeroUsize::new(128).expect("nonzero"),
                read_concurrency: NonZeroUsize::MIN,
                ..config()
            },
        )
        .await
        .expect("execute query");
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
        let concurrent = execute(&store, &runs, &snapshot, query, 3).await;
        assert_eq!(concurrent, limited, "{query}");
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
                    &config()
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

#[tokio::test]
async fn required_terms_limit_the_other_listings_across_blocks() {
    // Long "red", "blue" and "green" listings over many posting blocks; a short "rare".
    const ROWS: u64 = 1000;
    const RARE: [u64; 5] = [5, 7, 300, 301, 999];
    const DELETED: [u64; 2] = [7, 300];
    let blue = |row: u64| row.is_multiple_of(7);
    let green = |row: u64| row.is_multiple_of(3);
    let rare = |row: u64| RARE.contains(&row);
    let texts = (0..ROWS)
        .map(|row| {
            let mut text = "red".to_owned();
            if blue(row) {
                text.push_str(" blue");
            }
            if green(row) {
                text.push_str(" green");
            }
            if rare(row) {
                text.push_str(" rare");
            }
            text
        })
        .collect::<Vec<_>>();
    let texts = texts.iter().map(String::as_str).collect::<Vec<_>>();
    let other = ["red blue", "red"];
    let store = InMemory::new();
    let run = upload(&store, "run", build_run(&[("a", &texts), ("b", &other)])).await;
    let runs = [run];
    let files = BTreeMap::from([
        (
            "a".to_owned(),
            FileVisibility {
                row_count: ROWS,
                deleted_rows: &DELETED,
            },
        ),
        (
            "b".to_owned(),
            FileVisibility {
                row_count: 2,
                deleted_rows: &[],
            },
        ),
    ]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 1,
    };
    let expect = |matched: &dyn Fn(u64) -> bool| {
        (0..ROWS)
            .filter(|row| !DELETED.contains(row) && matched(*row))
            .collect::<Vec<_>>()
    };
    for (query, expected, in_b) in [
        (
            "+rare +red -green",
            expect(&|row| rare(row) && !green(row)),
            vec![],
        ),
        (
            "+blue +red -rare",
            expect(&|row| blue(row) && !rare(row)),
            vec![0],
        ),
        ("+rare \"red blue\"", expect(&rare), vec![]),
        (
            "+rare +\"red blue\"",
            expect(&|row| rare(row) && blue(row)),
            vec![],
        ),
        (
            "+red -\"red blue\" -green",
            expect(&|row| !blue(row) && !green(row)),
            vec![1],
        ),
        (
            "+green +(blue OR rare)",
            expect(&|row| green(row) && (blue(row) || rare(row))),
            vec![],
        ),
    ] {
        for config in [config(), lazy_positions()] {
            let mut request = SearchRequest::new(query, "body", usize::MAX);
            request.allow_regexes();
            let matched = matches(
                &store,
                &headers(),
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &config,
            )
            .await
            .expect("match query");
            let rows_in = |file: &str| {
                matched
                    .iter()
                    .filter(|matches| matches.file == file)
                    .flat_map(|matches| matches.rows.iter().map(u64::from))
                    .collect::<Vec<_>>()
            };
            assert_eq!(rows_in("a"), expected, "{query}");
            assert_eq!(rows_in("b"), in_b, "{query}");
        }
    }
}

#[tokio::test]
async fn a_file_left_out_of_the_snapshot_reads_no_postings() {
    // A caller leaves out a file whose statistics fail the query's filters. The run still
    // indexes it, but none of its listings may be read.
    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let bytes = build_run(&[("a", &["red apple", "blue"]), ("b", &["red car", "red"])]);
    let header = Header::decode(&bytes, bytes.len() as u64).expect("decode fixture header");
    let red_in_b = header
        .terms
        .iter()
        .find(|entry| entry.term == "red")
        .expect("red postings")
        .listings
        .iter()
        .find(|list| list.file_id == 1)
        .expect("red in b")
        .rows_bytes
        .clone();
    let run = upload(&local, "run", bytes).await;
    let store = read_store::ReadStore::new(local, BTreeMap::from([(Path::from("run"), red_in_b)]));
    let runs = [run];
    let visible = |row_count| FileVisibility {
        row_count,
        deleted_rows: &[],
    };
    let both = BTreeMap::from([("a".to_owned(), visible(2)), ("b".to_owned(), visible(2))]);
    let only_a = BTreeMap::from([("a".to_owned(), visible(2))]);
    for (files, expected, reads_b) in [(&both, vec![0, 0, 1], true), (&only_a, vec![0], false)] {
        let snapshot = Snapshot {
            files,
            total_field_bytes: 1,
        };
        assert_eq!(
            match_rows(&store, &runs, &snapshot, "red", &config()).await,
            expected
        );
        assert_eq!(store.take_length_bytes() > 0, reads_b);
    }
}

#[tokio::test]
async fn match_limits_cut_across_files_in_path_order() {
    let store = InMemory::new();
    let run = upload(
        &store,
        "run",
        build_run(&[
            ("a", &["red", "blue", "red"]),
            ("b", &["red red", "red blue", "blue"]),
        ]),
    )
    .await;
    let runs = [run];
    let visible = |row_count| FileVisibility {
        row_count,
        deleted_rows: &[],
    };
    let files = BTreeMap::from([("a".to_owned(), visible(3)), ("b".to_owned(), visible(3))]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 1,
    };
    for (query, limit, expected) in [
        (
            "red",
            usize::MAX,
            vec![("a", vec![0, 2]), ("b", vec![0, 1])],
        ),
        ("red", 3, vec![("a", vec![0, 2]), ("b", vec![0])]),
        ("red", 2, vec![("a", vec![0, 2])]),
        ("\"red blue\"", 1, vec![("b", vec![1])]),
        (
            "+red -\"red blue\"",
            3,
            vec![("a", vec![0, 2]), ("b", vec![0])],
        ),
    ] {
        let request = SearchRequest::new(query, "body", limit);
        let matched = matches(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &config(),
        )
        .await
        .expect("match query");
        let got = matched
            .iter()
            .map(|file| {
                (
                    file.file.as_str(),
                    file.rows.iter().map(u64::from).collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(got, expected, "{query} limit {limit}");
    }
}

#[tokio::test]
async fn a_term_lookup_reads_one_dictionary_block() {
    // 100 rows, each with its own term: four dictionary blocks.
    let texts = (0..100).map(|row| format!("t{row:03}")).collect::<Vec<_>>();
    let texts = texts.iter().map(String::as_str).collect::<Vec<_>>();
    let bytes = build_run(&[("a", &texts)]);
    let size = bytes.len() as u64;
    let end = RunHeader::index_end(&bytes, size)
        .expect("index end")
        .expect("whole run");
    let header = RunHeader::decode(&bytes, size).expect("decode");
    let dictionary = &header.dictionary;
    assert_eq!(dictionary.block_count(), 4);
    let blocks = dictionary.block_bytes(0).start..dictionary.block_bytes(3).end;
    let one_block = dictionary.block_bytes(dictionary.block_of("t050").expect("a block"));

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let run = upload(&local, "run", bytes).await;
    let store = read_store::ReadStore::new(local, BTreeMap::from([(Path::from("run"), blocks)]));
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 100,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 400,
    };
    // The first read ends at the end of the dictionary index, so it reads no block.
    let config = TextSearchConfig {
        index_read_bytes: std::num::NonZeroUsize::new(usize::try_from(end).expect("end"))
            .expect("nonzero"),
        ..config()
    };
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "t050", &config).await,
        [50]
    );
    assert_eq!(
        store.take_length_bytes(),
        one_block.end - one_block.start,
        "exactly the bytes of the term's block"
    );
    // A regex with a literal prefix reads only the blocks of that prefix.
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "body:/t05.*/", &config).await,
        (50..60).collect::<Vec<u64>>()
    );
    assert_eq!(store.take_length_bytes(), one_block.end - one_block.start);
}

#[tokio::test]
async fn rows_with_every_phrase_term_out_of_order_do_not_match_the_phrase() {
    // Each row has both "red" and "fox", so the sets alone cannot decide the phrase: a phrase
    // check that accepts every such row returns too many rows here.
    let texts = [
        "red fox",         // 0: the phrase
        "fox red",         // 1: reversed
        "red big fox",     // 2: one word apart
        "red fox red fox", // 3: the phrase twice
        "fox x x x x red", // 4: far apart
        "redder fox",      // 5: a prefix of the first word
    ];
    let store = InMemory::new();
    let run = upload(&store, "run", build_run(&[("a", &texts)])).await;
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: texts.len() as u64,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 1,
    };
    for (query, expected) in [
        ("\"red fox\"", vec![0, 3]),
        ("\"red fox\" OR big", vec![0, 2, 3]),
        ("+fox -\"red fox\"", vec![1, 2, 4, 5]),
        ("\"red fox\"~1", vec![0, 2, 3]),
        ("\"red f\"*", vec![0, 3]),
        ("big \"fox red\"", vec![1, 2, 3]),
    ] {
        for config in [config(), lazy_positions()] {
            assert_eq!(
                match_rows(&store, &runs, &snapshot, query, &config).await,
                expected,
                "{query}"
            );
        }
    }
}

/// Three files of 2,000 rows: `"red blue"` is in two rows of three, and every row has both
/// words. Rows differ in length, so scores differ.
async fn phrase_files() -> (
    tempfile::TempDir,
    read_store::ReadStore,
    Vec<RunObject>,
    BTreeMap<String, FileVisibility<'static>>,
    u64,
) {
    let rows = (0..2_000)
        .map(|row| {
            let phrase = if row % 3 == 0 { "blue red" } else { "red blue" };
            format!("{phrase}{}", " filler".repeat(1 + row % 37))
        })
        .collect::<Vec<_>>();
    let rows = rows.iter().map(String::as_str).collect::<Vec<_>>();
    let root = tempfile::tempdir().expect("create file store directory");
    let store = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let mut sections = BTreeMap::new();
    let mut runs = Vec::new();
    let mut files = BTreeMap::new();
    for file in ["a", "b", "c"] {
        let bytes = build_run(&[(file, &rows)]);
        let header = Header::decode(&bytes, bytes.len() as u64).expect("decode fixture header");
        sections.insert(Path::from(file), header.files[0].row_lengths_bytes.clone());
        runs.push(upload(&store, file, bytes).await);
        files.insert(
            file.to_owned(),
            FileVisibility {
                row_count: rows.len() as u64,
                deleted_rows: &[],
            },
        );
    }
    let field_bytes = 3 * rows.iter().map(|row| row.len() as u64).sum::<u64>();
    (
        root,
        read_store::ReadStore::new(store, sections),
        runs,
        files,
        field_bytes,
    )
}

/// Keeps the rows that the function returns. It rules out file "a".
struct Filter<F>(F);

impl<F> RowFilter for Filter<F>
where
    F: Fn(&str, RoaringBitmap) -> Result<RoaringBitmap, FilterError> + Send + Sync,
{
    fn may_keep(&self, file: &str) -> bool {
        file != "a"
    }

    fn keep(
        &self,
        file: &str,
        rows: RoaringBitmap,
    ) -> BoxFuture<'static, Result<RoaringBitmap, FilterError>> {
        std::future::ready((self.0)(file, rows)).boxed()
    }
}

#[tokio::test]
async fn a_row_filter_sees_every_matching_row_in_batches() {
    let (_root, store, runs, files, total_field_bytes) = phrase_files().await;
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes,
    };
    // `phrase_files` puts the words of every third row in the other order.
    for (query, per_file) in [("\"red blue\"", 1_333), ("red", 2_000)] {
        let seen = std::sync::atomic::AtomicU64::new(0);
        let filter = Filter(|_: &str, rows: RoaringBitmap| {
            assert!(rows.len() <= 100, "{} rows at once", rows.len());
            assert!(query == "red" || rows.iter().all(|row| row % 3 != 0));
            seen.fetch_add(rows.len(), std::sync::atomic::Ordering::Relaxed);
            Ok(rows)
        });
        let mut request = SearchRequest::new(query, "body", 1);
        request.filter_rows(&filter);
        let hits = search(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &TextSearchConfig {
                search_batch_size: NonZeroUsize::new(100).expect("nonzero"),
                ..config()
            },
        )
        .await
        .expect("execute query");
        assert_eq!(hits.len(), 1);
        // File "a" is ruled out. A full top-k leaves no row of the others out.
        assert_eq!(seen.into_inner(), 2 * per_file, "{query}");
    }
}

#[tokio::test]
async fn a_ruled_out_file_reads_no_positions() {
    let rows = vec!["red blue".to_owned(); 300];
    let (_root, store, run) = counted_run(&rows, |header| header.positions_bytes.clone()).await;
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 300,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 8 * 300,
    };
    let filter = Filter(|_: &str, rows: RoaringBitmap| Ok(rows));
    for (ruled_out, hits) in [(false, 5), (true, 0)] {
        let mut request = SearchRequest::new("\"red blue\"", "body", 5);
        if ruled_out {
            request.filter_rows(&filter);
        }
        let found = search(
            &store,
            &headers(),
            std::slice::from_ref(&run),
            &snapshot,
            &mut analyzer(),
            &request,
            &config(),
        )
        .await
        .expect("execute query");
        assert_eq!(found.len(), hits);
        assert_eq!(store.take_length_bytes() == 0, ruled_out);
    }
}

#[tokio::test]
async fn a_row_filter_applies_before_the_limit_and_keeps_scores() {
    let (_root, store, runs, files, total_field_bytes) = phrase_files().await;
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes,
    };
    // Nothing of "a", a few rows of "b", and every row of "c" past 1,000.
    let keeps = |file: &str, row: u64| match file {
        "a" => false,
        "b" => row % 500 == 1,
        _ => row > 1_000,
    };
    let filter = Filter(move |file: &str, rows: RoaringBitmap| {
        assert_ne!(file, "a", "ruled out");
        Ok(rows
            .iter()
            .filter(|&row| keeps(file, u64::from(row)))
            .collect())
    });
    let headers = headers();
    for query in ["\"red blue\"", "red", "red OR absent", "*"] {
        let all = search(
            &store,
            &headers,
            &runs,
            &snapshot,
            &mut analyzer(),
            &SearchRequest::new(query, "body", usize::MAX),
            &config(),
        )
        .await
        .expect("execute query");
        // The header reads, which cover these small runs whole, are cached from here on.
        store.take_length_bytes();
        for limit in [1, 5, 100, usize::MAX] {
            let expected = all
                .iter()
                .filter(|hit| keeps(&hit.file, hit.row))
                .take(limit)
                .collect::<Vec<_>>();
            let mut request = SearchRequest::new(query, "body", limit);
            request.filter_rows(&filter);
            let hits = search(
                &store,
                &headers,
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &config(),
            )
            .await
            .expect("execute query");
            assert_eq!(
                hits.iter().collect::<Vec<_>>(),
                expected,
                "{query} limit {limit}"
            );
            // Rows that the filter drops do not read their lengths.
            assert!(
                store.take_length_bytes() <= 8 * (4 + 999),
                "{query} limit {limit}"
            );
        }
    }
}

#[tokio::test]
async fn a_failed_or_misplaced_row_filter_is_an_error() {
    let (_root, store, runs, files, total_field_bytes) = phrase_files().await;
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes,
    };
    let filter = Filter(|_: &str, _: RoaringBitmap| Err("no such column".into()));
    let mut request = SearchRequest::new("red", "body", 5);
    request.filter_rows(&filter);
    let config = config();
    let failed = search(
        &store,
        &headers(),
        &runs,
        &snapshot,
        &mut analyzer(),
        &request,
        &config,
    )
    .await;
    assert!(
        matches!(&failed, Err(Error::Filter { source }) if source.to_string() == "no such column"),
        "{failed:?}"
    );
    let matched = matches(
        &store,
        &headers(),
        &runs,
        &snapshot,
        &mut analyzer(),
        &request,
        &config,
    )
    .await;
    assert!(
        matches!(matched, Err(Error::Unsupported { .. })),
        "{matched:?}"
    );
}

#[tokio::test]
async fn a_scored_phrase_reads_each_file_in_a_few_requests() {
    let (_root, store, runs, files, total_field_bytes) = phrase_files().await;
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes,
    };
    let headers = headers();
    let config = lazy_positions();
    for cached in [false, true] {
        let hits = search(
            &store,
            &headers,
            &runs,
            &snapshot,
            &mut analyzer(),
            &SearchRequest::new("\"red blue\"", "body", 100),
            &config,
        )
        .await
        .expect("execute query");
        assert_eq!(hits.len(), 100);
        // Per file: its postings, positions and row lengths, and, until they are cached, the
        // header in two reads and a dictionary block.
        let requests = store.take_requests();
        let per_file = if cached { 3 } else { 6 };
        assert_eq!(requests, 3 * per_file, "cached: {cached}");
    }
}

#[tokio::test]
async fn field_bytes_read_only_the_lengths_of_deleted_rows_once_known() {
    let (_root, store, runs, _, total_field_bytes) = phrase_files().await;
    let index = headers()
        .read(&store, &runs[0], &config())
        .await
        .expect("read header");
    store.take_length_bytes();
    let file = &index.files()[0];
    let path = &runs[0].path;
    // Row `i` holds `1 + i % 37` fillers of 7 bytes after an 8-byte phrase.
    let length = |row: u64| 8 + 7 * (1 + row % 37);
    let scattered = (0..2_000).filter(|row| row % 4 != 0).collect::<Vec<u64>>();
    for (deleted_rows, length_bytes) in [
        (&[0, 1, 40][..], 8 * 2_003),
        (&[], 0),
        (&[0, 1, 40], 8 * 3),
        (&scattered, 8 * 1_500),
    ] {
        let bytes = file
            .live_field_bytes(&store, path, deleted_rows)
            .await
            .expect("sum lengths");
        let deleted = deleted_rows.iter().map(|&row| length(row)).sum::<u64>();
        assert_eq!(bytes, total_field_bytes / 3 - deleted, "{deleted_rows:?}");
        assert_eq!(store.take_length_bytes(), length_bytes, "{deleted_rows:?}");
    }
    assert!(
        file.live_field_bytes(&store, path, &[2_000]).await.is_err(),
        "a deleted row past the end of the file"
    );
}

#[tokio::test]
async fn field_bytes_read_the_whole_section_for_scattered_deletes() {
    let rows = vec!["red".to_owned(); 3_000];
    let (_root, store, run) =
        counted_run(&rows, |header| header.files[0].row_lengths_bytes.clone()).await;
    let index = headers()
        .read(&store, &run, &config())
        .await
        .expect("read header");
    store.take_length_bytes();
    let deleted = (0..3_000).step_by(2).collect::<Vec<u64>>();
    // The first call also reads the section for the sum over every row.
    for reads in [2, 1] {
        let bytes = index.files()[0]
            .live_field_bytes(&store, &run.path, &deleted)
            .await
            .expect("sum lengths");
        assert_eq!(bytes, 3 * 1_500);
        assert_eq!(store.take_length_bytes(), reads * 8 * 3_000);
    }
}

#[tokio::test]
async fn concurrent_searches_read_a_length_section_once() {
    let (_root, store, runs, _, total_field_bytes) = phrase_files().await;
    let index = headers()
        .read(&store, &runs[0], &config())
        .await
        .expect("read header");
    store.take_length_bytes();
    let file = &index.files()[0];
    let sums = futures::future::join_all(
        (0..32).map(|_| file.live_field_bytes(&store, &runs[0].path, &[])),
    )
    .await;
    for sum in sums {
        assert_eq!(sum.expect("sum lengths"), total_field_bytes / 3);
    }
    assert_eq!(store.take_length_bytes(), 8 * 2_000);
}
