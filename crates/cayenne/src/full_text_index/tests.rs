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

use super::*;

const BODY: FullTextColumn<'_> = FullTextColumn {
    name: "body",
    analyzer: "test-analyzer-v1",
};

// Independent v1 fixture for three rows: [NULL, "fox red xx fox"] in a.vortex,
// and ["red"] in b.vortex. The analyzer drops "xx" and preserves its position.
fn fixture() -> Vec<u8> {
    let words =
        |values: &[u64]| -> Vec<u8> { values.iter().flat_map(|word| word.to_le_bytes()).collect() };
    [
        &words(&[1, 206, 2, 8])[..],
        b"a.vortex",
        &words(&[2, 310, 8]),
        b"b.vortex",
        &words(&[1, 326, 2, 3]),
        b"fox",
        &words(&[1, 0, 206, 24, 3]),
        b"red",
        &words(&[2, 0, 230, 24, 1, 254, 24]),
        &words(&[1, 2, 278, 1, 1, 294, 0, 1, 302]),
        &words(&[0, 3, 1, 0]),
        &words(&[0, 14, 3]),
    ]
    .concat()
}

#[test]
fn encoding_matches_v1_fixture() {
    let file_a = IndexedFile {
        name: "a.vortex",
        rows: &[
            IndexedRow {
                byte_len: 0,
                tokens: &[],
            },
            IndexedRow {
                byte_len: 14,
                tokens: &[
                    Token {
                        term: "fox",
                        position: 0,
                    },
                    Token {
                        term: "red",
                        position: 1,
                    },
                    Token {
                        term: "fox",
                        position: 3,
                    },
                ],
            },
        ],
    };
    let file_b = IndexedFile {
        name: "b.vortex",
        rows: &[IndexedRow {
            byte_len: 3,
            tokens: &[Token {
                term: "red",
                position: 0,
            }],
        }],
    };
    let run = encode_run("table-id", &BODY, &[file_b, file_a]).expect("encode input files");
    let expected = fixture();
    assert_eq!(run.bytes, expected);
    assert_eq!(run.record.table_id, "table-id");
    assert_eq!(run.record.row_count, 3);
    assert_eq!(run.record.size_bytes, 334);
    let digest = blake3::hash(&expected).to_hex();
    assert_eq!(run.record.run_name, format!("{digest}.fts"));
    let key = BODY.index_key();
    assert_eq!(run.record.index_key, key);
    assert_eq!(
        object_path(&Path::from("root/table-id"), &run.record).as_ref(),
        format!("root/table-id/_fts_index/{key}/{digest}.fts")
    );
    assert_ne!(
        key,
        FullTextColumn {
            analyzer: "test-analyzer-v2",
            ..BODY
        }
        .index_key()
    );
    assert_ne!(
        key,
        FullTextColumn {
            name: "title",
            ..BODY
        }
        .index_key()
    );
}

#[test]
fn header_decodes_from_an_object_store_prefix() {
    let bytes = fixture();
    assert_eq!(Header::byte_len(&bytes[..16], 334), Ok(206));
    let header = Header::decode(&bytes[..206], 334).expect("decode header only");
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count, file.row_lengths.clone()))
            .collect::<Vec<_>>(),
        [("a.vortex", 2, 310..326), ("b.vortex", 1, 326..334)]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .map(|entry| entry.term)
            .collect::<Vec<_>>(),
        ["fox", "red"]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .flat_map(|entry| &entry.listings)
            .map(|list| (list.file_id, list.bytes.clone()))
            .collect::<Vec<_>>(),
        [(0, 206..230), (0, 230..254), (1, 254..278)]
    );
    assert_eq!(header.positions, 278..310);
}

#[test]
fn malformed_headers_fail_before_requesting_body_ranges() {
    let mut bytes = fixture();
    assert_eq!(
        Header::decode(&bytes[..205], 334).err(),
        Some(Error::InvalidRun {
            reason: "truncated header"
        })
    );
    bytes[0] = 2;
    assert_eq!(
        Header::decode(&bytes, 334).err(),
        Some(Error::UnsupportedEncoding { encoding: 2 })
    );
    bytes[0] = 1;
    bytes[40..48].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_eq!(Header::decode(&bytes, 334).err(), Some(Error::SizeOverflow));
    bytes[40..48].copy_from_slice(&2_u64.to_le_bytes());
    bytes[123..131].copy_from_slice(&205_u64.to_le_bytes());
    assert_eq!(
        Header::decode(&bytes, 334).err(),
        Some(Error::InvalidRun {
            reason: "invalid posting list"
        })
    );
}

#[test]
fn file_without_tokens_still_has_one_length_per_row() {
    let run = encode_run(
        "table-id",
        &BODY,
        &[IndexedFile {
            name: "a.vortex",
            rows: &[
                IndexedRow {
                    byte_len: 0,
                    tokens: &[],
                },
                IndexedRow {
                    byte_len: 5,
                    tokens: &[],
                },
            ],
        }],
    )
    .expect("encode file with no tokens");
    let header = Header::decode(&run.bytes, run.record.size_bytes).expect("decode header");
    assert_eq!(header.terms.len(), 0);
    assert_eq!(header.positions, 64..64);
    assert_eq!(header.files[0].row_lengths, 64..80);
    assert_eq!(
        &run.bytes[64..80],
        &[0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0]
    );
}

#[test]
fn rejects_repeated_positions_for_a_term_in_one_row() {
    let error = encode_run(
        "table-id",
        &BODY,
        &[IndexedFile {
            name: "a.vortex",
            rows: &[IndexedRow {
                byte_len: 3,
                tokens: &[
                    Token {
                        term: "red",
                        position: 0,
                    },
                    Token {
                        term: "red",
                        position: 0,
                    },
                ],
            }],
        }],
    )
    .err();
    assert_eq!(
        error,
        Some(Error::InvalidRun {
            reason: "positions for a row and term must increase"
        })
    );
}
