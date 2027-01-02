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
    Error, FileVisibility, Hit, MatchPlan, RunHeaderCache, RunObject, SearchRequest, Snapshot,
    TextSearchConfig, matches, plan_matches, search,
};
use cayenne_text_search::{Header, IndexedFile, IndexedRow, RunHeader, Token, encode_run};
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
        ..TextSearchConfig::default()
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
        match_rows(
            &store,
            &runs,
            &snapshot,
            "red AND blue",
            &TextSearchConfig::default()
        )
        .await,
        [5, 200]
    );
    assert_eq!(store.take_length_bytes(), 0, "matched terms");
    // The counter sees positions when a phrase reads them: the whole slices of "red" and
    // "blue", in the same request as their rows.
    assert_eq!(
        match_rows(
            &store,
            &runs,
            &snapshot,
            "\"red blue\"",
            &TextSearchConfig::default()
        )
        .await,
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
    // "red" is at positions 0 and 1 of every row: the values 0 and 0 per posting. A full block
    // of 128 postings packs them at width zero, one byte; the last 44 postings are two
    // one-byte varints each. Only row 200 has "blue", so only the second block is read.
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
    assert_eq!(store.take_length_bytes(), 1);
    // Read with its rows, the whole slice is read once.
    assert_eq!(
        match_rows(
            &store,
            &runs,
            &snapshot,
            "\"red red\" AND blue",
            &TextSearchConfig::default()
        )
        .await,
        [200]
    );
    assert_eq!(store.take_length_bytes(), 1 + 1 + 2 * 44);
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
    for config in [TextSearchConfig::default(), lazy_positions()] {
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
        for config in [TextSearchConfig::default(), lazy_positions()] {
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
    // The row's length is the last packed byte of its row-lengths block.
    let last = bytes.len() - 1;
    bytes[last] = 0;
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
async fn later_run_error_cancels_stalled_header_read() {
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let first = upload(&local, "first", build_run(&[("a", &["red"])])).await;
    let missing = RunObject {
        path: Path::from("missing"),
        size_bytes: first.size_bytes,
    };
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
    let mut store = read_store::ReadStore::new(local, BTreeMap::new());
    store.stall_first();
    // No third run can release the first. The missing run must fail the plan immediately.
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        plan_matches(
            &store,
            &headers(),
            &[first, missing],
            &snapshot,
            &mut analyzer(),
            &SearchRequest::new("red", "body", usize::MAX),
            &TextSearchConfig::default(),
        ),
    )
    .await
    .expect("second read error must not wait for the first");
    assert!(
        matches!(result, Err(Error::Read { path, source: object_store::Error::NotFound { .. } }) if path.as_ref() == "missing")
    );
    store.resume();
}

#[tokio::test]
async fn stalled_run_does_not_block_later_lookups_or_change_ownership() {
    use futures::TryStreamExt;
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let runs = [
        upload(&local, "first", build_run(&[("a", &["red", "red"])])).await,
        // This run completes first, but its copy of a must not win.
        upload(
            &local,
            "second",
            build_run(&[("a", &["blue", "blue"]), ("b", &["red", "blue"])]),
        )
        .await,
        upload(&local, "third", build_run(&[("c", &["blue", "red"])])).await,
    ];
    let files = ["a", "b", "c"]
        .into_iter()
        .map(|file| {
            (
                file.to_owned(),
                FileVisibility {
                    row_count: 2,
                    deleted_rows: &[],
                },
            )
        })
        .collect();
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 20,
    };
    let config = TextSearchConfig {
        read_concurrency: NonZeroUsize::new(2).expect("two concurrent reads"),
        ..TextSearchConfig::default()
    };
    let mut store = read_store::ReadStore::new(local, BTreeMap::new());
    for query in ["red", "body:/re.*/"] {
        store.stall_first();
        let mut request = SearchRequest::new(query, "body", usize::MAX);
        request.allow_regexes();
        // With two slots, only completion of the second read lets the third start.
        let plan = tokio::time::timeout(
            Duration::from_secs(5),
            plan_matches(
                &store,
                &headers(),
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &config,
            ),
        )
        .await
        .expect("a completed read must free its slot")
        .expect("plan matches")
        .expect("nonempty query");
        store.resume();
        let names = plan.files().map(str::to_owned).collect();
        let found = plan
            .stream(&store, &runs, names, std::sync::Arc::new(|_| true), 2)
            .map_ok(|m| (m.file, m.rows.into_iter().collect::<Vec<_>>()))
            .try_collect::<Vec<_>>()
            .await
            .expect("read rows");
        assert_eq!(
            found,
            [
                ("a".to_owned(), vec![0, 1]),
                ("b".to_owned(), vec![0]),
                ("c".to_owned(), vec![1])
            ],
            "{query}"
        );
    }
}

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
            // Each file's block offset index, then whole blocks of 128 packed lengths.
            assert_eq!((exhaustive_bytes, limited_bytes), (413, 205));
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
async fn regex_scans_match_the_source_across_blocks_and_cached_lookups() {
    // More than eight pages triggers an uncached scan. The common prefixes include
    // multibyte characters, complete terms and branches after a dead transition.
    let rows = (0..4_000)
        .flat_map(|id| {
            [
                "connect",
                "connection",
                "connections",
                "connector",
                "transaction",
            ]
            .map(|word| format!("café{id:04}{word}"))
        })
        .collect::<Vec<_>>();
    let texts = rows.iter().map(String::as_str).collect::<Vec<_>>();
    let bytes = build_run(&[("a", &texts)]);
    let header = RunHeader::decode(&bytes, bytes.len() as u64).expect("decode run");
    assert!(header.dictionary.page_count() > 8);
    let store = InMemory::new();
    let runs = [upload(&store, "run", bytes).await];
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
    let cache = headers();
    let check = async |query: &str, accepts: fn(&str) -> bool| {
        let mut request = SearchRequest::new(query, "Body", usize::MAX);
        request.allow_regexes();
        let actual = matches(
            &store,
            &cache,
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &TextSearchConfig::default(),
        )
        .await
        .expect("match regex")
        .into_iter()
        .flat_map(|file| file.rows.into_iter().map(u64::from))
        .collect::<Vec<_>>();
        let expected = rows
            .iter()
            .enumerate()
            .filter_map(|(id, text)| accepts(text).then_some(id as u64))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "{query}");
    };
    tokio::join!(
        check("Body:/.*tion/", |text| text.ends_with("tion")),
        check("Body:/.*nnec.*/", |text| text.contains("nnec")),
    );
    // 'connection' and 'connections' fail on the same byte. 'connector' must
    // resume from the live state before that byte.
    check("Body:/café[0-9]{4}connector/", |text| {
        text.ends_with("connector")
    })
    .await;
    check("Body:/.*absent/", |_| false).await;
    // Two literal prefixes share a cached block but select different entries.
    check("Body:/café0000conn.*/", |text| {
        text.starts_with("café0000conn")
    })
    .await;
    check("Body:/café0000tran.*/", |text| {
        text.starts_with("café0000tran")
    })
    .await;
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
        for config in [TextSearchConfig::default(), lazy_positions()] {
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
            match_rows(
                &store,
                &runs,
                &snapshot,
                "red",
                &TextSearchConfig::default()
            )
            .await,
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
            &TextSearchConfig::default(),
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
async fn a_term_lookup_reads_one_dictionary_page() {
    // 20,000 rows, each with its own term: 625 dictionary blocks over several pages.
    let texts = (0..20_000)
        .map(|row| format!("t{row:05}"))
        .collect::<Vec<_>>();
    let texts = texts.iter().map(String::as_str).collect::<Vec<_>>();
    let bytes = build_run(&[("a", &texts)]);
    let size = bytes.len() as u64;
    let end = RunHeader::index_end(&bytes, size)
        .expect("index end")
        .expect("whole run");
    let header = RunHeader::decode(&bytes, size).expect("decode");
    let dictionary = &header.dictionary;
    assert!(dictionary.page_count() > 4);
    let pages = dictionary.pages_bytes();
    let page_of = |term: &str| dictionary.page_bytes(dictionary.page_of(term).expect("a page"));
    let one_page = page_of("t07777");
    assert!(one_page.end - one_page.start <= 32 << 10);

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let run = upload(&local, "run", bytes).await;
    let store = read_store::ReadStore::new(local, BTreeMap::from([(Path::from("run"), pages)]));
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 20_000,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 6 * 20_000,
    };
    // The first read ends at the end of the dictionary root, so it reads no page.
    let config = TextSearchConfig {
        index_read_bytes: std::num::NonZeroUsize::new(usize::try_from(end).expect("end"))
            .expect("nonzero"),
        ..TextSearchConfig::default()
    };
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "t07777", &config).await,
        [7777]
    );
    assert_eq!(
        store.take_length_bytes(),
        one_page.end - one_page.start,
        "exactly the bytes of the term's page"
    );
    // A regex with a literal prefix reads only the pages of that prefix.
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "body:/t0777.*/", &config).await,
        (7770..7780).collect::<Vec<u64>>()
    );
    assert_eq!(store.take_length_bytes(), one_page.end - one_page.start);
    // Terms in two pages read both pages, as one range when the pages are adjacent.
    let other = page_of("t15000");
    assert_eq!(
        match_rows(&store, &runs, &snapshot, "t07777 t15000", &config).await,
        [7777, 15000]
    );
    assert_eq!(
        store.take_length_bytes(),
        (one_page.end - one_page.start) + (other.end - other.start)
    );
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
        for config in [TextSearchConfig::default(), lazy_positions()] {
            assert_eq!(
                match_rows(&store, &runs, &snapshot, query, &config).await,
                expected,
                "{query}"
            );
        }
    }
}

/// The single-term count of `query`, or `None` when the shortcut does not apply.
async fn single_term_count(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    query: &str,
) -> Option<u64> {
    let mut request = SearchRequest::new(query, "body", usize::MAX);
    request.allow_regexes();
    // A small first header read, so a count of the bytes read from ROWS sees only postings.
    let config = TextSearchConfig {
        index_read_bytes: std::num::NonZeroUsize::MIN,
        ..TextSearchConfig::default()
    };
    let plan = plan_matches(
        store,
        &headers(),
        runs,
        snapshot,
        &mut analyzer(),
        &request,
        &config,
    )
    .await
    .expect("plan query")?;
    plan.single_term_count(store, runs, 4)
        .await
        .expect("count query")
}

#[tokio::test]
async fn single_term_counts_read_rows_only_for_files_with_deletes() {
    // "red" is in every row of "a" (300 rows, two full posting blocks and a partial one) and in
    // the even rows of "b". Deletes hit rows with and without "red".
    let a = red_rows(300, &[5, 200]);
    let b = (0..50)
        .map(|row| if row % 2 == 0 { "red car" } else { "blue car" })
        .collect::<Vec<_>>();
    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let a_rows = a.iter().map(String::as_str).collect::<Vec<_>>();
    let bytes = build_run(&[("a", &a_rows), ("b", &b)]);
    let header = Header::decode(&bytes, bytes.len() as u64).expect("decode fixture header");
    let rows_section = header.rows_bytes.clone();
    let run = upload(&local, "run", bytes).await;
    let store =
        read_store::ReadStore::new(local, BTreeMap::from([(Path::from("run"), rows_section)]));
    let runs = [run];
    let deletes_b: &[u64] = &[0, 1, 2, 48];
    for (deleted_a, deleted_b) in [
        (&[][..], &[][..]),
        (&[][..], deletes_b),
        (&[0_u64, 5, 299][..], deletes_b),
    ] {
        let files = BTreeMap::from([
            (
                "a".to_owned(),
                FileVisibility {
                    row_count: 300,
                    deleted_rows: deleted_a,
                },
            ),
            (
                "b".to_owned(),
                FileVisibility {
                    row_count: 50,
                    deleted_rows: deleted_b,
                },
            ),
        ]);
        let snapshot = Snapshot {
            files: &files,
            total_field_bytes: 1,
        };
        for query in ["red", "+red", "red^2", "(red)", "blue", "car"] {
            store.take_length_bytes();
            let count = single_term_count(&store, &runs, &snapshot, query)
                .await
                .unwrap_or_else(|| panic!("{query} takes the single-term count"));
            let shortcut_rows_bytes = store.take_length_bytes();
            let expected = match_rows(
                &store,
                &runs,
                &snapshot,
                query,
                &TextSearchConfig::default(),
            )
            .await
            .len() as u64;
            assert_eq!(count, expected, "{query} {deleted_a:?} {deleted_b:?}");
            // Without deletes the count reads no ROWS slice at all.
            if deleted_a.is_empty() && deleted_b.is_empty() {
                assert_eq!(shortcut_rows_bytes, 0, "{query}");
            }
        }
        assert_eq!(
            single_term_count(&store, &runs, &snapshot, "absent").await,
            Some(0)
        );
    }
}

#[tokio::test]
async fn queries_that_are_not_one_term_do_not_take_the_single_term_count() {
    let store = InMemory::new();
    let run = upload(
        &store,
        "run",
        build_run(&[("a", &["red fox", "red", "blue fox"])]),
    )
    .await;
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 3,
            deleted_rows: &[1],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 1,
    };
    for query in [
        "red fox",
        "+red +fox",
        "+red -fox",
        "-red",
        "\"red fox\"",
        "body:/re.*/",
        "red OR *",
        "red red",
    ] {
        let count = single_term_count(&store, &runs, &snapshot, query).await;
        // "red red" names one term twice; it is still one term.
        if query == "red red" {
            assert_eq!(count, Some(1), "{query}");
        } else {
            assert_eq!(count, None, "{query}");
        }
    }
}

async fn count_plan(
    store: &dyn ObjectStore,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    query: &str,
) -> MatchPlan {
    let mut request = SearchRequest::new(query, "Body", usize::MAX);
    request.allow_regexes();
    plan_matches(
        store,
        &headers(),
        runs,
        snapshot,
        &mut analyzer(),
        &request,
        &TextSearchConfig::default(),
    )
    .await
    .expect("plan count")
    .expect("nonempty expression")
}

#[tokio::test]
async fn regex_counts_read_postings_only_for_overlap_or_deletes() {
    use futures::TryStreamExt;
    use std::sync::Arc;

    // File a has just one matching term, b has a row matching two terms, c has
    // a deletion and d has no matches. The second run also contains a (not owned)
    // and a file outside the snapshot. Neither can contribute to the count.
    let a = ["connection connection", "unrelated", "connection"];
    let b = ["connection transaction", "transaction", "unrelated"];
    let c = ["transaction", "transaction", "unrelated"];
    let d = ["unrelated", "", "unrelated"];
    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let first = build_run(&[("a", &a), ("d", &d)]);
    let section = Header::decode(&first, first.len() as u64)
        .expect("decode fixture header")
        .rows_bytes;
    let second = build_run(&[("a", &a), ("b", &b), ("c", &c), ("stale", &a)]);
    let runs = [
        upload(&local, "first", first).await,
        upload(&local, "second", second).await,
    ];
    let store = read_store::ReadStore::new(local, BTreeMap::from([(Path::from("first"), section)]));
    let files = ["a", "b", "c", "d"]
        .into_iter()
        .map(|name| {
            (
                name.to_owned(),
                FileVisibility {
                    row_count: 3,
                    deleted_rows: if name == "c" { &[0] } else { &[] },
                },
            )
        })
        .collect();
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    let plan = count_plan(&store, &runs, &snapshot, "Body:/.*tion/").await;
    let (count, remaining) = plan
        .split_dictionary_count(plan.files().map(str::to_owned).collect())
        .expect("split dictionary count");
    assert_eq!(count, 2);
    assert_eq!(remaining, ["b", "c"]);
    let matches = plan
        .stream(&store, &runs, remaining, Arc::new(|_| true), 2)
        .map_ok(|file| (file.file, file.rows.into_iter().collect::<Vec<_>>()))
        .try_collect::<Vec<_>>()
        .await
        .expect("read remaining postings");
    assert_eq!(
        matches,
        [("b".to_owned(), vec![0, 1]), ("c".to_owned(), vec![1])]
    );
    assert_eq!(store.take_length_bytes(), 0, "first run needs no postings");
    // Independent oracle over the visible input rows, counting each row at most once.
    let expected = a
        .iter()
        .chain(&b)
        .chain(&c[1..])
        .chain(&d)
        .filter(|text| text.split_whitespace().any(|term| term.ends_with("tion")))
        .count() as u64;
    assert_eq!(
        count
            + matches
                .iter()
                .map(|(_, rows)| rows.len() as u64)
                .sum::<u64>(),
        expected
    );
}

#[tokio::test]
async fn regex_counts_require_the_regex_alone_to_decide_membership() {
    use futures::TryStreamExt;
    use std::sync::Arc;

    let store = InMemory::new();
    let (run, files) = single_file(&store, &["connection", "other", "connection"]).await;
    let runs = [run];
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    // Unary + and a score boost preserve the two matching rows. A negation or
    // optional regex next to * must still evaluate rows without the term.
    let expected = [
        ("+Body:/.*tion/", 2, vec![]),
        ("(Body:/.*tion/)^2", 2, vec![]),
        // Tantivy parses the unparenthesized boosted value as a literal.
        ("Body:/.*tion/^2", 0, vec![]),
        ("-Body:/.*tion/", 0, vec![1]),
        ("Body:/.*tion/ OR *", 0, vec![0, 1, 2]),
    ];
    let mut actual = Vec::new();
    for (query, _, _) in &expected {
        let plan = count_plan(&store, &runs, &snapshot, query).await;
        let (count, remaining) = plan
            .split_dictionary_count(plan.files().map(str::to_owned).collect())
            .expect("split dictionary count");
        let rows = plan
            .stream(&store, &runs, remaining, Arc::new(|_| true), 1)
            .map_ok(|file| file.rows)
            .try_collect::<Vec<_>>()
            .await
            .expect("read remaining rows")
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        actual.push((*query, count, rows));
    }
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn dictionary_counts_reject_impossible_posting_counts() {
    let store = InMemory::new();
    let mut bytes = build_run(&[("a", &["connection", "", ""])]);
    // The last three header varints are posting count, ROWS size and
    // POSITIONS size, each one byte in this fixture.
    let end = usize::try_from(Header::byte_len(&bytes, bytes.len() as u64).expect("header size"))
        .expect("header offset");
    assert_eq!(bytes[end - 3], 1);
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 3,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    // Two postings fit in this file but not in the two-byte ROWS slice.
    // Four exceed even the physical row count.
    for bad_count in [2, 4] {
        bytes[end - 3] = bad_count;
        let runs = [upload(&store, &format!("bad-count-{bad_count}"), bytes.clone()).await];
        let regex = count_plan(&store, &runs, &snapshot, "Body:/.*tion/").await;
        let literal = count_plan(&store, &runs, &snapshot, "connection").await;
        for result in [
            regex
                .split_dictionary_count(regex.files().map(str::to_owned).collect())
                .map(|(count, _)| Some(count)),
            literal.single_term_count(&store, &runs, 1).await,
        ] {
            assert!(
                matches!(
                    result,
                    Err(Error::Format {
                        source: cayenne_text_search::Error::InvalidRun {
                            reason: "invalid posting count"
                        }
                    })
                ),
                "header count {bad_count}: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn dictionary_counts_accept_dense_full_and_partial_blocks() {
    // With all row gaps and frequencies minus one zero, each full 128-posting
    // block needs only two width bytes. A partial block uses two varints per row.
    for count in [1, 127, 128, 129, 255, 256, 257] {
        let store = InMemory::new();
        let (run, files) = single_file(&store, &vec!["connection"; count]).await;
        let runs = [run];
        let snapshot = Snapshot {
            files: &files,
            total_field_bytes: 0,
        };
        let regex = count_plan(&store, &runs, &snapshot, "Body:/.*tion/").await;
        assert_eq!(
            regex
                .split_dictionary_count(regex.files().map(str::to_owned).collect())
                .expect("count dense postings"),
            (count as u64, vec![]),
        );
        assert_eq!(
            single_term_count(&store, &runs, &snapshot, "connection").await,
            Some(count as u64)
        );
    }
}

/// A later run has a conflicting copy of file A. Its delayed header must not
/// hold up the first owner's dictionary or (for scores) its postings.
#[tokio::test]
async fn earlier_runs_progress_while_later_headers_are_pending() {
    use cayenne_text_search::query::{count_matches, plan_matches};
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let first = build_run(&[("A", &["red", "red"])]);
    let index = RunHeader::decode(&first, first.len() as u64).expect("decode run");
    let block = index.dictionary.page_bytes(0).start;
    let rows = index.dictionary.rows_bytes().start;
    let runs = [
        upload(&local, "first", first).await,
        upload(
            &local,
            "late",
            build_run(&[("A", &["tan", "tan"]), ("B", &["red", "tan"])]),
        )
        .await,
        upload(&local, "last", build_run(&[("C", &["tan", "red"])])).await,
    ];
    let mut store = read_store::ReadStore::new(local, BTreeMap::new());
    let files = BTreeMap::from([
        (
            "A".to_owned(),
            FileVisibility {
                row_count: 2,
                deleted_rows: &[0],
            },
        ),
        (
            "B".to_owned(),
            FileVisibility {
                row_count: 2,
                deleted_rows: &[],
            },
        ),
        (
            "C".to_owned(),
            FileVisibility {
                row_count: 2,
                deleted_rows: &[],
            },
        ),
    ]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 15,
    };
    let config = TextSearchConfig {
        read_concurrency: NonZeroUsize::new(2).expect("two reads"),
        ..Default::default()
    };
    let request = SearchRequest::new("red", "Body", usize::MAX);
    store.hold_header("late", "first", block);
    let plan = tokio::time::timeout(
        Duration::from_secs(5),
        plan_matches(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &config,
        ),
    )
    .await
    .expect("dictionary must progress before the late header")
    .expect("plan a term")
    .expect("nonempty query");
    assert_eq!(plan.files().collect::<Vec<_>>(), ["A", "B", "C"]);
    store.check_released();

    store.hold_header("late", "first", rows);
    let hits = tokio::time::timeout(
        Duration::from_secs(5),
        search(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &request,
            &config,
        ),
    )
    .await
    .expect("postings must progress before the late header")
    .expect("score matches");
    assert_eq!(
        hits.iter()
            .map(|hit| (hit.file.as_str(), hit.row))
            .collect::<Vec<_>>(),
        [("A", 1), ("B", 0), ("C", 1)]
    );
    store.check_released();

    // With two slots, the last run can release the first only once the
    // second has completed. It must never take ownership of file A.
    for (held, release, offset) in [("first", "last", 0), ("late", "first", rows)] {
        store.hold_header(held, release, offset);
        let count = tokio::time::timeout(
            Duration::from_secs(5),
            count_matches(
                &store,
                &headers(),
                &runs,
                &snapshot,
                &mut analyzer(),
                &request,
                &config,
            ),
        )
        .await
        .expect("count reads must not stall behind a slower run")
        .expect("count matches");
        assert_eq!(count, 3);
        store.check_released();
    }

    // No read releases this header. Propagate the second run's failure
    // without waiting for it, and cancel the held read.
    store.hold_header("first", "never", 0);
    let missing = RunObject {
        path: Path::from("missing"),
        size_bytes: runs[0].size_bytes,
    };
    let first = runs.into_iter().next().expect("first run");
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        count_matches(
            &store,
            &headers(),
            &[first, missing],
            &snapshot,
            &mut analyzer(),
            &request,
            &config,
        ),
    )
    .await
    .expect("later read error must cancel an earlier read")
    .expect_err("missing run");
    tokio::time::timeout(Duration::from_secs(5), store.wait_for_read())
        .await
        .expect("the held header must have started before cancellation");
    assert!(
        matches!(error, Error::Read{path, source: object_store::Error::NotFound { .. }} if path.as_ref() == "missing")
    );
    store.check_released();
}

#[tokio::test]
async fn counts_sharing_runs_cancel_independently_and_validate_coverage() {
    use cayenne_text_search::query::count_matches;
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let first = build_run(&[("A", &["red", "red"])]);
    let index = RunHeader::decode(&first, first.len() as u64).expect("decode run");
    let rows = index.dictionary.rows_bytes().start;
    let runs = [
        upload(&local, "first", first).await,
        upload(&local, "second", build_run(&[("B", &["red", "red"])])).await,
    ];
    let mut store = read_store::ReadStore::new(local, BTreeMap::new());
    let visible = || FileVisibility {
        row_count: 2,
        deleted_rows: &[],
    };
    let both = BTreeMap::from([("A".to_owned(), visible()), ("B".to_owned(), visible())]);
    let snapshot = Snapshot {
        files: &both,
        total_field_bytes: 12,
    };
    let request = SearchRequest::new("red", "Body", usize::MAX);
    let config = TextSearchConfig {
        read_concurrency: std::num::NonZeroUsize::MIN,
        ..Default::default()
    };

    // A missing owner is known at the last header. Do not wait on A's postings.
    store.hold_read(("first", rows), "never", 0);
    let error = tokio::time::timeout(
        Duration::from_secs(5),
        count_matches(
            &store,
            &headers(),
            &runs[..1],
            &snapshot,
            &mut analyzer(),
            &request,
            &config,
        ),
    )
    .await
    .expect("reject incomplete coverage before reading postings")
    .expect_err("no index for B");
    assert!(matches!(
        error,
        Error::InvalidSnapshot {
            reason: "at least one live file has no index run"
        }
    ));
    store.check_released();

    let cache = headers();
    let second = BTreeMap::from([(
        "B".to_owned(),
        FileVisibility {
            row_count: 2,
            deleted_rows: &[1],
        },
    )]);
    let other = Snapshot {
        files: &second,
        total_field_bytes: 3,
    };
    store.hold_read(("first", rows), "never", 0);
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut first_analyzer = analyzer();
        tokio::select! {
            result = count_matches(&store, &cache, &runs, &snapshot, &mut first_analyzer, &request, &config) => panic!("A must be held: {result:?}"),
            result = async {
                store.wait_for_read().await;
                count_matches(&store, &cache, &runs, &other, &mut analyzer(), &request, &config).await
            } => assert_eq!(result.expect("independent count"), 1),
        }
    }).await.expect("second snapshot must progress while A is stalled");
    store.check_released();
}

#[tokio::test]
async fn a_buffered_header_can_reject_incomplete_coverage_before_dictionary_reads() {
    use cayenne_text_search::query::count_matches;
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let config = TextSearchConfig {
        read_concurrency: std::num::NonZeroUsize::new(2).expect("two reads"),
        ..Default::default()
    };
    let cache = headers();
    let mut runs = Vec::new();
    let mut files = BTreeMap::new();
    let mut blocks = BTreeMap::new();
    for name in ["A", "B", "C", "D"] {
        files.insert(
            name.to_owned(),
            FileVisibility {
                row_count: 1,
                deleted_rows: &[],
            },
        );
        if name != "D" {
            let bytes = build_run(&[(name, &["red"])]);
            let index = RunHeader::decode(&bytes, bytes.len() as u64).expect("decode run");
            blocks.insert(Path::from(name), index.dictionary.page_bytes(0));
            let run = upload(&local, name, bytes).await;
            if name != "A" {
                cache
                    .read(&local, &run, &config)
                    .await
                    .expect("warm header");
            }
            runs.push(run);
        }
    }
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 12,
    };
    let request = SearchRequest::new("red", "Body", usize::MAX);
    let first_block = blocks[&Path::from("A")].clone();
    let mut store = read_store::ReadStore::new(local, blocks);
    // Hold A while B and C return from the cache. Claim the entire prefix
    // on A's completion, even though there are only two dictionary slots.
    store.hold_header("A", "never", 0);
    let mut text = analyzer();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            count_matches(
                &store, &cache, &runs, &snapshot, &mut text, &request, &config
            ),
            async {
                store.wait_for_read().await;
                store.release();
            }
        )
    })
    .await
    .expect("coverage validation");
    assert!(matches!(
        result,
        Err(Error::InvalidSnapshot {
            reason: "at least one live file has no index run"
        })
    ));
    assert_eq!(
        store.take_total_bytes(),
        first_block.end - first_block.start,
        "only the header prefix of A touches a dictionary page"
    );
    store.check_released();
}

/// A large owner must not drain all its postings before later runs get
/// a chance to claim files. One of the two slots waits on the last header.
#[tokio::test]
async fn posting_backlog_leaves_room_for_later_run_discovery() {
    use cayenne_text_search::query::count_matches;
    use std::num::NonZeroUsize;
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let names = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let first = build_run(&names.map(|name| (name, &["red"][..])));
    let rows = RunHeader::decode(&first, first.len() as u64)
        .expect("first header")
        .dictionary
        .rows_bytes();
    let bytes = rows.end - rows.start;
    let runs = [
        upload(&local, "first", first).await,
        upload(&local, "late", build_run(&[("i", &["red"])])).await,
        upload(&local, "last", build_run(&[("j", &["red"])])).await,
    ];
    let files = names
        .into_iter()
        .chain(["i", "j"])
        .map(|name| {
            (
                name.to_owned(),
                FileVisibility {
                    row_count: 1,
                    deleted_rows: &[],
                },
            )
        })
        .collect();
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 30,
    };
    let mut store =
        read_store::ReadStore::new(local, BTreeMap::from([(Path::from("first"), rows)]));
    store.hold_header("late", "last", 0);
    let config = TextSearchConfig {
        read_concurrency: NonZeroUsize::new(2).expect("two reads"),
        ..Default::default()
    };
    let count = tokio::time::timeout(
        Duration::from_secs(5),
        count_matches(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &SearchRequest::new("red", "Body", usize::MAX),
            &config,
        ),
    )
    .await
    .expect("header progress")
    .expect("count");
    assert_eq!(count, 10);
    // All eight equal-size postings are in the header prefix. One is
    // fetched separately before the next free slot goes to discovery.
    assert_eq!(store.bytes_at_release(), bytes + bytes / names.len() as u64);
    assert_eq!(store.take_payload_bytes(), bytes);
    store.check_released();
}

#[tokio::test]
async fn concurrent_phrase_streams_share_a_plan_but_not_candidate_batches() {
    use cayenne_text_search::query::{FileMatches, plan_matches};
    use futures::TryStreamExt;
    use std::sync::Arc;
    use std::time::Duration;

    let root = tempfile::tempdir().expect("create file store directory");
    let local = LocalFileSystem::new_with_prefix(root.path()).expect("open file store");
    let wide = format!("{}red fox", "pad ".repeat(64));
    let a = build_run(&[("A", &["red fox", "red blue fox", &wide])]);
    let b = build_run(&[("B", &["fox red", "red fox red fox", "red fox"])]);
    let start = |bytes: &[u8]| {
        Header::decode(bytes, bytes.len() as u64)
            .expect("run header")
            .terms
            .iter()
            .find(|entry| entry.term == "fox")
            .expect("phrase term")
            .listings[0]
            .rows_bytes
            .start
    };
    let mut store = read_store::ReadStore::new(local, BTreeMap::new());
    store.hold_read(("first", start(&a)), "second", start(&b));
    let runs = [
        upload(&store, "first", a).await,
        upload(&store, "second", b).await,
    ];
    let files = BTreeMap::from([
        (
            "A".to_owned(),
            FileVisibility {
                row_count: 3,
                deleted_rows: &[],
            },
        ),
        (
            "B".to_owned(),
            FileVisibility {
                row_count: 3,
                deleted_rows: &[2],
            },
        ),
    ]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    let config = TextSearchConfig {
        match_batch_size: std::num::NonZeroUsize::MIN,
        ..Default::default()
    };
    let plan = plan_matches(
        &store,
        &headers(),
        &runs,
        &snapshot,
        &mut analyzer(),
        &SearchRequest::new("\"red fox\"", "Body", usize::MAX),
        &config,
    )
    .await
    .expect("plan")
    .expect("non-empty phrase");
    let a = plan.stream(
        &store,
        &runs,
        vec!["A".into(), "B".into()],
        Arc::new(|_| true),
        1,
    );
    let b = plan.stream(
        &store,
        &runs,
        vec!["B".into(), "A".into()],
        Arc::new(|name| name == "B"),
        1,
    );
    let (both, only_b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(a.try_collect::<Vec<_>>(), async {
            store.wait_for_read().await;
            b.try_collect::<Vec<_>>().await
        })
    })
    .await
    .expect("both streams progress")
    .expect("both streams read");
    let hits_a = || FileMatches {
        file: "A".into(),
        rows: [0, 2].into_iter().collect(),
    };
    let hits_b = || FileMatches {
        file: "B".into(),
        rows: [1].into_iter().collect(),
    };
    assert_eq!(both, [hits_a(), hits_b()]);
    assert_eq!(only_b, [hits_b()]);
    store.check_released();
}

#[tokio::test]
async fn dense_postings_preserve_physical_rows_across_bitmap_containers() {
    use cayenne_text_search::query::count_matches;

    // Cross both the 128-posting and 2^16-row boundaries with nonconsecutive
    // terms, overlapping hits, deleted rows and a final partial block.
    let rows = (0..65_829_u64)
        .map(|row| match row % 6 {
            0 => "red fox",
            2 | 4 => "red",
            3 => "fox red",
            _ => "",
        })
        .collect::<Vec<_>>();
    let deleted = [0, 127, 128, 255, 65_534, 65_535, 65_536, 65_826];
    let store = InMemory::new();
    let runs = [upload(&store, "run", build_run(&[("a", &rows)])).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: rows.len() as u64,
            deleted_rows: &deleted,
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    let config = TextSearchConfig::default();
    for (query, accepted) in [
        ("+red +fox", &["red fox", "fox red"][..]),
        ("+red -fox", &["red"][..]),
        ("red fox", &["red fox", "fox red", "red"][..]),
        ("\"red fox\"", &["red fox"][..]),
    ] {
        let expected = rows
            .iter()
            .zip(0_u64..)
            .filter_map(|(text, row)| {
                (accepted.contains(text) && !deleted.contains(&row)).then_some(row)
            })
            .collect::<Vec<_>>();
        let count = count_matches(
            &store,
            &headers(),
            &runs,
            &snapshot,
            &mut analyzer(),
            &SearchRequest::new(query, "Body", usize::MAX),
            &config,
        )
        .await
        .expect("count live rows");
        assert_eq!(count, expected.len() as u64, "{query}");
        assert_eq!(
            match_rows(&store, &runs, &snapshot, query, &config).await,
            expected,
            "{query}"
        );
    }
}

#[tokio::test]
async fn unordered_batches_defer_phrase_positions_until_demand() {
    use futures::TryStreamExt;
    use std::num::NonZeroUsize;

    // Each block contains 128 rows of "red red", so its two position gaps
    // are both zero per row. The format stores only the width byte per block.
    let rows = red_rows(384, &[]);
    let (_root, store, run) = counted_run(&rows, red_positions).await;
    let runs = [run];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 384,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    let config = TextSearchConfig {
        match_batch_size: NonZeroUsize::new(128).expect("one block"),
        ..lazy_positions()
    };
    let plan = plan_matches(
        &store,
        &headers(),
        &runs,
        &snapshot,
        &mut analyzer(),
        &SearchRequest::new("\"red red\"", "Body", usize::MAX),
        &config,
    )
    .await
    .expect("plan phrase")
    .expect("non-empty query");
    let mut batches = plan
        .unordered_batches(&store, &runs, "a")
        .await
        .expect("load postings");
    assert_eq!(store.take_length_bytes(), 0);
    for start in [0, 128, 256] {
        let rows = batches
            .try_next()
            .await
            .expect("read positions")
            .expect("phrase matches");
        assert_eq!(store.take_length_bytes(), 1);
        assert_eq!(rows, (start..start + 128).collect());
    }
    assert_eq!(batches.try_next().await.expect("end of file"), None);
}

#[tokio::test]
async fn unordered_batches_reject_an_invalid_last_row_before_returning_the_first() {
    let store = InMemory::new();
    let mut bytes = build_run(&[("a", &["red", "", "red"])]);
    // The two postings use varint pairs (row gap, frequency minus one).
    // Keep the first row valid and move the second from row 2 to row 3.
    let start = usize::try_from(Header::byte_len(&bytes, bytes.len() as u64).expect("header size"))
        .expect("ROWS offset");
    assert_eq!(&bytes[start..start + 4], &[0, 0, 1, 0]);
    bytes[start + 2] = 2;
    let runs = [upload(&store, "run", bytes).await];
    let files = BTreeMap::from([(
        "a".to_owned(),
        FileVisibility {
            row_count: 3,
            deleted_rows: &[],
        },
    )]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: 0,
    };
    let plan = count_plan(&store, &runs, &snapshot, "red").await;
    assert!(matches!(
        plan.unordered_batches(&store, &runs, "a").await,
        Err(Error::Format {
            source: cayenne_text_search::Error::InvalidRun {
                reason: "posting row outside the file"
            }
        })
    ));
}
