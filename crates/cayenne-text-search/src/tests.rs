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

// Independent v2 fixture for three rows: [NULL, "fox red xx fox"] in a.vortex,
// and ["red"] in b.vortex. The analyzer drops "xx" and preserves its position.
// Each posting list is varints: row delta, frequency, first position, position deltas.
fn fixture() -> Vec<u8> {
    let words =
        |values: &[u64]| -> Vec<u8> { values.iter().flat_map(|word| word.to_le_bytes()).collect() };
    [
        &words(&[2, 206, 2, 8])[..],
        b"a.vortex",
        &words(&[2, 216, 8]),
        b"b.vortex",
        &words(&[1, 232, 2, 3]),
        b"fox",
        &words(&[1, 0, 206, 4, 3]),
        b"red",
        &words(&[2, 0, 210, 3, 1, 213, 3]),
        // fox in a: row 1, 2 positions: 0, 3.
        &[1, 2, 0, 3],
        // red in a: row 1, 1 position: 1. red in b: row 0, 1 position: 0.
        &[1, 1, 1, 0, 1, 0],
        &words(&[0, 14, 3]),
    ]
    .concat()
}

#[test]
fn encoding_matches_v2_fixture() {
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
    let run = encode_run(&[file_b, file_a]).expect("encode input files");
    let expected = fixture();
    assert_eq!(run.bytes, expected);
    assert_eq!(run.row_count, 3);
    assert_eq!(run.bytes.len() as u64, 240);
    let digest = blake3::hash(&expected).to_hex();
    assert_eq!(run.run_name(), format!("{digest}.fts"));
    let key = BODY.index_key();
    let key_bytes =
        b"cayenne:full-text-index\x02\0\0\0\0\0\0\0\x04\0\0\0\0\0\0\0bodytest-analyzer-v1";
    assert_eq!(key, format!("fts-v2-{}", blake3::hash(key_bytes).to_hex()));
    assert_eq!(
        object_path(&Path::from("root/table-id"), &key, &run.run_name()).as_ref(),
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
    assert_eq!(Header::byte_len(&bytes[..16], 240), Ok(206));
    let header = Header::decode(&bytes[..206], 240).expect("decode header only");
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count, file.row_lengths.clone()))
            .collect::<Vec<_>>(),
        [("a.vortex", 2, 216..232), ("b.vortex", 1, 232..240)]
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
        [(0, 206..210), (0, 210..213), (1, 213..216)]
    );
    assert_eq!(header.postings, 206..216);
}

#[test]
fn malformed_headers_fail_before_requesting_body_ranges() {
    let mut bytes = fixture();
    assert_eq!(
        Header::decode(&bytes[..205], 240).err(),
        Some(Error::InvalidRun {
            reason: "truncated header"
        })
    );
    bytes[0] = 1;
    assert_eq!(
        Header::decode(&bytes, 240).err(),
        Some(Error::UnsupportedEncoding { encoding: 1 })
    );
    bytes[0] = 2;
    bytes[40..48].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_eq!(Header::decode(&bytes, 240).err(), Some(Error::SizeOverflow));
    bytes[40..48].copy_from_slice(&2_u64.to_le_bytes());
    bytes[123..131].copy_from_slice(&205_u64.to_le_bytes());
    assert_eq!(
        Header::decode(&bytes, 240).err(),
        Some(Error::InvalidRun {
            reason: "invalid posting list"
        })
    );
}

#[test]
fn file_without_tokens_still_has_one_length_per_row() {
    let run = encode_run(&[IndexedFile {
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
    }])
    .expect("encode file with no tokens");
    let header = Header::decode(&run.bytes, run.bytes.len() as u64).expect("decode header");
    assert_eq!(header.terms.len(), 0);
    assert_eq!(header.postings, 64..64);
    assert_eq!(header.files[0].row_lengths, 64..80);
    assert_eq!(
        &run.bytes[64..80],
        &[0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0]
    );
}

#[test]
fn rejects_repeated_positions_for_a_term_in_one_row() {
    let error = encode_run(&[IndexedFile {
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
    }])
    .err();
    assert_eq!(
        error,
        Some(Error::InvalidRun {
            reason: "positions for a row and term must increase"
        })
    );
}

#[test]
fn absorbed_single_file_builders_encode_like_one_build() {
    // Each file is built alone under a placeholder name, then absorbed under its final name.
    let mut a = RunBuilder::default();
    a.start_file("tmp/a").expect("start a");
    a.end_row(0).expect("null row");
    for (term, position) in [("fox", 0), ("red", 1), ("fox", 3)] {
        a.add_token(term, position).expect("add token");
    }
    a.end_row(14).expect("end row");
    let mut b = RunBuilder::default();
    b.start_file("tmp/b").expect("start b");
    b.add_token("red", 0).expect("add token");
    b.end_row(3).expect("end row");

    let mut run = RunBuilder::default();
    run.absorb(b, &["b.vortex"]).expect("absorb b");
    run.absorb(a, &["a.vortex"]).expect("absorb a");
    assert_eq!(run.row_count(), 3);
    assert_eq!(run.finish().expect("encode").bytes, fixture());
}
