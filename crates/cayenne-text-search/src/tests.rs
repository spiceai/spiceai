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

// A fixture written by hand from the format in the crate documentation, not by the
// encoder. Three rows: [NULL, "fox red xx fox"] in a.vortex and ["red reds"] in b.vortex.
// The analyzer drops "xx" and keeps its position. "reds" is front-coded against "red", and
// every listing is one partial (varint) block.
fn fixture() -> Vec<u8> {
    let words =
        |values: &[u64]| -> Vec<u8> { values.iter().flat_map(|word| word.to_le_bytes()).collect() };
    [
        // Prefix: encoding 3, header_bytes 83.
        &words(&[3, 83])[..],
        // Sizes: rows_bytes 8, positions_bytes 5.
        &[8, 5],
        // Files: 2, then (path, row count, row lengths bytes).
        &[2, 8],
        b"a.vortex",
        &[2, 10, 8],
        b"b.vortex",
        &[1, 10],
        // Dictionary index: 3 terms, 1 block, 32 block bytes; block 0 starts with "fox" at
        // offset 0 of the blocks, ROWS and POSITIONS.
        &[3, 1, 32, 3],
        b"fox",
        &[0, 0, 0],
        // "fox": shared 0, suffix "fox", 1 listing: file 0, 1 posting, rows 2 bytes,
        // positions 2 bytes.
        &[0, 3],
        b"fox",
        &[1, 0, 1, 2, 2],
        // "red": shared 0, suffix "red", 2 listings: file 0 (1, 2, 1), file 0 + 1 (1, 2, 1).
        &[0, 3],
        b"red",
        &[2, 0, 1, 2, 1, 1, 1, 2, 1],
        // "reds": shared 3 ("red"), suffix "s", 1 listing: file 1 (1, 2, 1).
        &[3, 1],
        b"s",
        &[1, 1, 1, 2, 1],
        // ROWS, at 83. Each slice: no skip table, then (row gap, frequency - 1).
        // fox/a: row 1, frequency 2. red/a: row 1, frequency 1. red/b and reds/b: row 0.
        &[1, 1],
        &[1, 0],
        &[0, 0],
        &[0, 0],
        // POSITIONS, at 91. fox/a: 0 and 3 (gap 3 - 0 - 1 = 2). red/a: 1. red/b: 0. reds/b: 1.
        &[0, 2],
        &[1],
        &[0],
        &[1],
        // Row lengths, at 96. a.vortex: one block at offset 8, width 4, 0 and 14 packed as
        // 0 | 14 << 4. b.vortex: one block at offset 8, width 4, 8.
        &words(&[8]),
        &[4, 224],
        &words(&[8]),
        &[4, 8],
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
            byte_len: 8,
            tokens: &[
                Token {
                    term: "red",
                    position: 0,
                },
                Token {
                    term: "reds",
                    position: 1,
                },
            ],
        }],
    };
    let run = encode_run(&[file_b, file_a]).expect("encode input files");
    let expected = fixture();
    assert_eq!(run.bytes, expected);
    assert_eq!(run.row_count, 3);
    assert_eq!(run.bytes.len() as u64, 116);
    let digest = blake3::hash(&expected).to_hex();
    assert_eq!(run.run_name(), format!("{digest}.fts"));
    let key = BODY.index_key();
    let key_bytes =
        b"cayenne:full-text-index\x03\0\0\0\0\0\0\0\x04\0\0\0\0\0\0\0bodytest-analyzer-v1";
    assert_eq!(key, format!("fts-v1-{}", blake3::hash(key_bytes).to_hex()));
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
    assert_eq!(Header::byte_len(&bytes[..16], 116), Ok(83));
    let header = Header::decode(&bytes[..83], 116).expect("decode header only");
    assert_eq!(
        header
            .files
            .iter()
            .map(|file| (file.name, file.row_count, file.row_lengths_bytes.clone()))
            .collect::<Vec<_>>(),
        [("a.vortex", 2, 96..106), ("b.vortex", 1, 106..116)]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .map(|entry| entry.term.as_str())
            .collect::<Vec<_>>(),
        ["fox", "red", "reds"]
    );
    assert_eq!(
        header
            .terms
            .iter()
            .flat_map(|entry| &entry.listings)
            .map(|list| (
                list.file_id,
                list.posting_count,
                list.rows_bytes.clone(),
                list.positions_bytes.clone()
            ))
            .collect::<Vec<_>>(),
        [
            (0, 1, 83..85, 91..93),
            (0, 1, 85..87, 93..94),
            (1, 1, 87..89, 94..95),
            (1, 1, 89..91, 95..96)
        ]
    );
    assert_eq!(header.rows_bytes, 83..91);
    assert_eq!(header.positions_bytes, 91..96);
}

#[test]
fn malformed_headers_fail_before_requesting_body_ranges() {
    let invalid = |reason| Some(Error::InvalidRun { reason });
    let bytes = fixture();
    assert_eq!(
        Header::decode(&bytes[..82], 116).err(),
        invalid("truncated header")
    );
    let corrupt = |index: usize, value: u8| {
        let mut bytes = fixture();
        bytes[index] = value;
        Header::decode(&bytes, 116).err()
    };
    assert_eq!(
        corrupt(0, 1),
        Some(Error::UnsupportedEncoding { encoding: 1 })
    );
    // 11 row-length bytes for a.vortex put the row lengths past the end of the run.
    assert_eq!(
        corrupt(29, 11),
        invalid("row lengths must end at the end of the run")
    );
    // 8 bytes cannot hold the index and a block for a.vortex.
    assert_eq!(
        corrupt(29, 8),
        invalid("row lengths too short for the file's rows")
    );
    // The index names ROWS offset 1 for the first block.
    assert_eq!(
        corrupt(49, 1),
        invalid("dictionary index disagrees with its blocks")
    );
    // The second "red" listing repeats file 0.
    assert_eq!(
        corrupt(71, 0),
        invalid("unknown or out-of-order posting file ID")
    );
    // The first "red" listing has no postings.
    assert_eq!(corrupt(68, 0), invalid("empty posting list"));
    // "reds" shares 4 bytes with the 3-byte "red".
    assert_eq!(corrupt(75, 4), invalid("invalid shared term prefix"));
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
    assert_eq!(header.rows_bytes, 33..33);
    assert_eq!(header.positions_bytes, 33..33);
    assert_eq!(header.files[0].row_lengths_bytes, 33..43);
    // One block at offset 8: width 3, then 0 | 5 << 3.
    assert_eq!(&run.bytes[33..43], &[8, 0, 0, 0, 0, 0, 0, 0, 3, 40]);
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
fn separate_file_builders_encode_like_one_build() {
    let mut a = FileBuilder::default();
    a.end_row(0).expect("null row");
    for (term, position) in [("fox", 0), ("red", 1), ("fox", 3)] {
        a.add_token(term, position).expect("add token");
    }
    a.end_row(14).expect("end row");
    let mut b = FileBuilder::default();
    b.add_token("red", 0).expect("add token");
    b.add_token("reds", 1).expect("add token");
    b.end_row(8).expect("end row");
    assert_eq!(a.row_count(), 2);

    let run = encode_files([("b.vortex", &b), ("a.vortex", &a)]).expect("encode");
    assert_eq!(run.bytes, fixture());
    assert_eq!(run.row_count, 3);
    // The builders are only read, so a retried publication can encode them again.
    let again = encode_files([("a.vortex", &a), ("b.vortex", &b)]).expect("encode again");
    assert_eq!(again.bytes, run.bytes);
    assert_eq!(
        encode_files([("a.vortex", &a), ("a.vortex", &b)]).err(),
        Some(Error::InvalidRun {
            reason: "duplicate data file"
        })
    );
}

#[test]
fn dictionary_blocks_split_across_merged_files() {
    // More terms than one dictionary block, spread over two files, with shared terms.
    let mut a = FileBuilder::default();
    let mut b = FileBuilder::default();
    let mut one = RunBuilder::default();
    one.start_file("a.vortex").expect("start a");
    for index in 0..40_u64 {
        let term = format!("t{index:02}");
        a.add_token(&term, 0).expect("add token");
        a.end_row(3).expect("end row");
        one.add_token(&term, 0).expect("add token");
        one.end_row(3).expect("end row");
    }
    one.start_file("b.vortex").expect("start b");
    for index in (20..70_u64).step_by(2) {
        let term = format!("t{index:02}");
        b.add_token(&term, 0).expect("add token");
        b.add_token(&term, 2).expect("add token");
        b.end_row(5).expect("end row");
        one.add_token(&term, 0).expect("add token");
        one.add_token(&term, 2).expect("add token");
        one.end_row(5).expect("end row");
    }
    let merged = encode_files([("b.vortex", &b), ("a.vortex", &a)]).expect("encode");
    assert_eq!(merged.bytes, one.finish().expect("encode one").bytes);
    let header = Header::decode(&merged.bytes, merged.bytes.len() as u64).expect("decode");
    assert_eq!(header.terms.len(), 55);
    assert_eq!(
        header
            .terms
            .iter()
            .find(|entry| entry.term == "t30")
            .map(|entry| entry.listings.len()),
        Some(2)
    );
}

/// One file of 100 rows; row `i` has the one term `t{i:03}`, so the dictionary has four blocks.
fn hundred_terms() -> EncodedRun {
    let mut builder = RunBuilder::default();
    builder.start_file("a.vortex").expect("start file");
    for row in 0..100 {
        builder
            .add_token(&format!("t{row:03}"), 0)
            .expect("add token");
        builder.end_row(4).expect("end row");
    }
    builder.finish().expect("encode")
}

#[test]
fn the_index_end_is_found_from_the_first_bytes() {
    let run = hundred_terms();
    let size = run.bytes.len() as u64;
    let header_len = Header::byte_len(&run.bytes, size).expect("header size");
    let end = RunHeader::index_end(&run.bytes, size)
        .expect("index end")
        .expect("whole run");
    assert!(end < header_len, "the blocks follow the index");
    // The bytes up to the index end are enough to find it.
    let prefix = usize::try_from(end).expect("end");
    assert_eq!(
        RunHeader::index_end(&run.bytes[..prefix], size).expect("index end"),
        Some(end)
    );
    // The fixed prefix alone is not.
    assert_eq!(RunHeader::index_end(&run.bytes[..20], size), Ok(None));
}

#[test]
fn a_run_header_decodes_without_its_blocks_and_blocks_decode_alone() {
    let run = hundred_terms();
    let size = run.bytes.len() as u64;
    let end = RunHeader::index_end(&run.bytes, size)
        .expect("index end")
        .expect("whole run");
    let header = RunHeader::decode(&run.bytes[..usize::try_from(end).expect("end")], size)
        .expect("decode without blocks");
    let dictionary = &header.dictionary;
    assert_eq!(header.files.len(), 1);
    assert_eq!(dictionary.term_count(), 100);
    assert_eq!(dictionary.block_count(), 4);

    // One block, decoded from its own bytes, equals the same terms of a full decode.
    let full = Header::decode(&run.bytes, size).expect("full decode");
    let range = dictionary.block_bytes(2);
    let bytes = &run.bytes
        [usize::try_from(range.start).expect("start")..usize::try_from(range.end).expect("end")];
    let block = dictionary.decode_block(2, bytes).expect("decode block 2");
    assert_eq!(block.len(), 32);
    for (decoded, expected) in block.iter().zip(&full.terms[64..96]) {
        assert_eq!(decoded.term, expected.term);
        assert_eq!(
            decoded.listings[0].rows_bytes,
            expected.listings[0].rows_bytes
        );
        assert_eq!(
            decoded.listings[0].positions_bytes,
            expected.listings[0].positions_bytes
        );
    }
    // A block's bytes do not decode as another block.
    assert!(dictionary.decode_block(1, bytes).is_err());
    assert_eq!(
        dictionary.decode_block(9, bytes).err(),
        Some(Error::BlockNotLoaded { block: 9 })
    );
}

#[test]
fn a_term_needs_one_block_and_a_range_needs_its_blocks() {
    use std::ops::Bound;

    let run = hundred_terms();
    let header = RunHeader::decode(&run.bytes, run.bytes.len() as u64).expect("decode");
    let dictionary = &header.dictionary;
    assert_eq!(dictionary.block_of("t050"), Some(1));
    assert_eq!(dictionary.block_of("t000"), Some(0));
    // Before the first term no block can hold a term.
    assert_eq!(dictionary.block_of("a"), None);
    assert_eq!(dictionary.block_of("zzz"), Some(3));
    assert_eq!(
        dictionary.blocks_between(
            Bound::Included(b"t030".as_slice()),
            Bound::Excluded(b"t070".as_slice())
        ),
        0..3
    );
    assert_eq!(
        dictionary.blocks_between(Bound::Unbounded, Bound::Unbounded),
        0..4
    );
}
