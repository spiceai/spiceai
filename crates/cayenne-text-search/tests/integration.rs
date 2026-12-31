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

#![expect(
    clippy::expect_used,
    reason = "fixture helpers report the operation that failed"
)]

use cayenne_text_search::analyzer::Analyzer;
use cayenne_text_search::{
    FullTextColumn, Header, IndexedFile, IndexedRow, Token, encode_run, object_path,
};
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};
use tantivy::tokenizer::{LowerCaser, SimpleTokenizer, TextAnalyzer, TokenStream};

#[test]
fn analyzers_produce_the_expected_terms() {
    let hash = "0123456789abcdef".repeat(4);
    let text = format!("ORDERS café 東京 K9 İD {hash}");
    let terms = |mut analyzer: TextAnalyzer| {
        let mut terms = Vec::new();
        analyzer.token_stream(&text).process(&mut |token| {
            terms.push(token.text.clone());
        });
        terms
    };

    let english = tantivy::tokenizer::TokenizerManager::default()
        .get("en_stem")
        .expect("Tantivy provides the English stemmer");
    assert_eq!(terms(Analyzer::English.build()), terms(english));
    assert_eq!(
        terms(Analyzer::Standard.build()),
        ["orders", "café", "東京", "k9", "i\u{307}d", &hash]
    );
    // Searchbench splits lowercase text on `[^a-z0-9]+` with DuckDB's Unicode lowercase.
    assert_eq!(
        terms(Analyzer::Ascii.build()),
        ["orders", "caf", "k9", "id", &hash]
    );
}

#[tokio::test]
async fn analyzed_run_can_be_read_by_object_store_range() {
    let text = "CAFÉ café";
    let mut analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(LowerCaser)
        .build();
    let mut stream = analyzer.token_stream(text);
    let mut terms_with_positions = Vec::new();
    while stream.advance() {
        let token = stream.token();
        terms_with_positions.push((token.text.clone(), token.position as u64));
    }
    let tokens = terms_with_positions
        .iter()
        .map(|(term, position)| Token {
            term,
            position: *position,
        })
        .collect::<Vec<_>>();
    let run = encode_run(&[IndexedFile {
        name: "snapshot/file.vortex",
        rows: &[IndexedRow {
            byte_len: text.len() as u64,
            tokens: &tokens,
        }],
    }])
    .expect("encode Tantivy tokens");
    let column = FullTextColumn {
        name: "body",
        analyzer: "simple-lowercase-v1",
    };
    let path = object_path(&Path::from("table"), &column.index_key(), &run.run_name());
    let store = InMemory::new();
    let size = run.bytes.len() as u64;
    store
        .put(&path, run.bytes.into())
        .await
        .expect("upload immutable run");
    let prefix = store
        .get_range(&path, 0..16)
        .await
        .expect("read header prefix");
    let header_len = Header::byte_len(&prefix, size).expect("read header size");
    let bytes = store
        .get_range(&path, 0..header_len)
        .await
        .expect("read complete header");
    let header = Header::decode(&bytes, size).expect("decode header");
    assert_eq!(header.files.as_slice().len(), 1);
    assert_eq!(header.files[0].name, "snapshot/file.vortex");
    assert_eq!(header.terms.as_slice().len(), 1);
    assert_eq!(header.terms[0].term, "café");
    let list = &header.terms[0].listings[0];
    assert_eq!(list.file_id, 0);
    // One posting; ROWS: row 0, frequency 2 (stored as 1).
    assert_eq!(list.posting_count, 1);
    let rows = store
        .get_range(&path, list.rows_bytes.clone())
        .await
        .expect("read rows");
    assert_eq!(rows.as_ref(), &[0, 1]);
    // POSITIONS: 0, then 1 as the gap 1 - 0 - 1.
    let positions = store
        .get_range(&path, list.positions_bytes.clone())
        .await
        .expect("read positions");
    assert_eq!(positions.as_ref(), &[0, 0]);
    assert_eq!(header.positions_bytes, list.positions_bytes);
    let lengths = store
        .get_range(&path, header.files[0].row_lengths_bytes.clone())
        .await
        .expect("read row lengths");
    assert_eq!(
        cayenne_text_search::decode_row_lengths(&lengths, 1).expect("decode row lengths"),
        [11]
    );
}

#[path = "integration/query.rs"]
mod query;
