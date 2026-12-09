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

use cayenne_text_search::query::{
    Error, FileVisibility, Hit, RunObject, SearchRequest, Snapshot, search,
};
use cayenne_text_search::{Header, IndexedFile, IndexedRow, Token, encode_run};
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use tantivy::collector::TopDocs;
use tantivy::query::QueryParser;
use tantivy::schema::{
    INDEXED, IndexRecordOption, STORED, Schema, TextFieldIndexing, TextOptions, Value,
};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, StopWordFilter, TextAnalyzer, TokenStream};
use tantivy::{Index, TantivyDocument, doc};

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

async fn upload(store: &InMemory, name: &str, bytes: Vec<u8>) -> RunObject {
    let path = Path::from(name);
    let size_bytes = bytes.len() as u64;
    store.put(&path, bytes.into()).await.expect("upload run");
    RunObject { path, size_bytes }
}

async fn execute(
    store: &InMemory,
    runs: &[RunObject],
    snapshot: &Snapshot<'_>,
    query: &str,
    limit: usize,
) -> Vec<Hit> {
    let request = SearchRequest {
        query,
        column: "body",
        limit,
    };
    search(store, runs, snapshot, &mut analyzer(), &request)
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
async fn boolean_and_phrase_matches_agree_with_a_tantivy_index() -> tantivy::Result<()> {
    let store = InMemory::new();
    let a = [
        "Connection timeout",
        "timeout connection",
        "connection retry timeout",
        "connection timeout",
        "",
        "timeout timeout",
    ];
    let b = ["timeout retry connection", "connection", "retry"];
    let first = upload(
        &store,
        "first",
        build_run(&[("a", &a), ("retired", &["connection timeout"])]),
    )
    .await;
    let second = upload(&store, "second", build_run(&[("a", &a), ("b", &b)])).await;
    let runs = [first, second];
    let files = BTreeMap::from([
        (
            "a".to_owned(),
            FileVisibility {
                row_count: 6,
                deleted_rows: &[3],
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

    // Use a real Tantivy index of the visible documents as the match oracle.
    let mut schema = Schema::builder();
    let indexing = TextFieldIndexing::default()
        .set_tokenizer("test-analyzer")
        .set_index_option(IndexRecordOption::WithFreqsAndPositions);
    let field = schema.add_text_field(
        "body",
        TextOptions::default().set_indexing_options(indexing),
    );
    let id = schema.add_u64_field("id", INDEXED | STORED);
    let index = Index::create_in_ram(schema.build());
    index.tokenizers().register("test-analyzer", analyzer());
    let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
    let mut live = Vec::new();
    for (file, rows) in [("a", a.as_slice()), ("b", b.as_slice())] {
        for (row, text) in rows.iter().enumerate() {
            if file == "a" && row == 3 {
                continue;
            }
            writer.add_document(doc!(field => *text, id => live.len() as u64))?;
            live.push((file, row as u64, *text));
        }
    }
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    let parser = QueryParser::for_index(&index, vec![field]);
    let snapshot = Snapshot {
        files: &files,
        total_field_bytes: live.iter().map(|(_, _, text)| text.len() as u64).sum(),
    };
    for (input, oracle_input) in [
        ("connection AND timeout", "connection AND timeout"),
        ("connection timeout", "connection timeout"),
        ("body:\"connection timeout\"", "body:\"connection timeout\""),
        ("\"timeout timeout\"", "\"timeout timeout\""),
        ("connection AND NOT retry", "+connection -retry"),
        (
            "(connection AND retry) OR \"timeout timeout\"",
            "(connection AND retry) OR \"timeout timeout\"",
        ),
        ("NOT timeout", "* -timeout"),
        ("*", "*"),
    ] {
        let query = parser
            .parse_query(oracle_input)
            .expect("parse oracle query");
        let matches = searcher.search(&query, &TopDocs::with_limit(live.len()).order_by_score())?;
        let mut expected = matches
            .iter()
            .map(|&(_, address)| {
                let doc = searcher
                    .doc::<TantivyDocument>(address)
                    .expect("read oracle hit");
                let hit = doc
                    .get_first(id)
                    .and_then(|value| value.as_u64())
                    .expect("stored row ID");
                let (file, row, _) = live[usize::try_from(hit).expect("oracle ID fits usize")];
                (file, row)
            })
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert!(
            !expected.is_empty(),
            "oracle case {input} must be non-vacuous"
        );
        assert_eq!(
            addresses(&execute(&store, &runs, &snapshot, input, 100).await),
            expected,
            "{input}"
        );
    }
    assert_eq!(
        addresses(&execute(&store, &runs, &snapshot, "missing", 100).await),
        Vec::<(&str, u64)>::new(),
    );
    Ok(())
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
    let request = SearchRequest {
        query: "\"red red\"",
        column: "body",
        limit: 5,
    };
    assert!(matches!(
        search(&store, &runs, &snapshot, &mut analyzer(), &request).await,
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
    let request = SearchRequest {
        query: "red",
        column: "body",
        limit: 1,
    };
    assert!(matches!(
        search(&store, &[], &snapshot, &mut analyzer(), &request).await,
        Err(Error::InvalidSnapshot {
            reason: "at least one live file has no index run"
        }),
    ));
}

#[tokio::test]
async fn top_hits_include_later_batches_and_preserve_tie_order() {
    let store = InMemory::new();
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
